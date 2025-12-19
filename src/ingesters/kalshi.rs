use crate::models::{Exchange, MarketUpdate, PriceLevel, UpdateType};
use crate::traits::{IngesterConfig, MarketIngester};
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose, Engine};
use chrono::{DateTime, Utc};
use futures::{SinkExt, StreamExt};
use rand::Rng;
use rsa::{
    pkcs1::DecodeRsaPrivateKey,
    pkcs8::DecodePrivateKey,
    RsaPrivateKey,
};
use rsa::signature::{RandomizedSigner, SignatureEncoding};
use rsa::pss::BlindedSigningKey;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::HashMap;
use std::fs;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

const KALSHI_WS_URL: &str = "wss://api.elections.kalshi.com/trade-api/ws/v2";

/// Kalshi WebSocket message types
/// 
/// IMPORTANT: Kalshi binary markets only return BIDS, not asks.
/// The reciprocal relationship is:
/// - YES BID at price X = NO ASK at price (100 - X)
/// - NO BID at price Y = YES ASK at price (100 - Y)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum KalshiMessage {
    /// Subscribe to channels
    Subscribe {
        channels: Vec<String>,
        market_tickers: Vec<String>,
    },
    /// Subscription confirmation
    Subscribed {
        msg: String,
        #[serde(default)]
        sid: i64,
    },
    /// Order book snapshot
    /// yes and no are arrays of [price, quantity] representing BIDS only
    OrderbookSnapshot {
        market_ticker: String,
        /// YES bids: [[price, quantity], ...]
        #[serde(default)]
        yes: Vec<[i64; 2]>,
        /// NO bids: [[price, quantity], ...]
        #[serde(default)]
        no: Vec<[i64; 2]>,
        #[serde(default)]
        ts: Option<i64>,
    },
    /// Order book delta update
    OrderbookDelta {
        market_ticker: String,
        price: i64,
        delta: i64,
        /// "yes" or "no" - indicates which side's bid changed
        side: String,
        #[serde(default)]
        ts: Option<i64>,
    },
    /// Error message
    Error {
        msg: String,
        #[serde(default)]
        code: Option<i32>,
    },
    /// Heartbeat/ping
    #[serde(other)]
    Unknown,
}

/// Kalshi WebSocket ingester with authentication
/// 
/// Handles binary prediction market orderbooks where:
/// - YES bids + NO bids are provided
/// - YES asks are implied from NO bids (100 - NO_bid_price)
/// - NO asks are implied from YES bids (100 - YES_bid_price)
/// 
/// Requires API key authentication for WebSocket connections
pub struct KalshiIngester {
    config: IngesterConfig,
    market_mappings: HashMap<String, String>, // kalshi_id -> canonical_id
    private_key: Option<RsaPrivateKey>,
    ws_stream: Option<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
}

impl KalshiIngester {
    pub fn new(config: IngesterConfig) -> Self {
        let mut cfg = config;
        if cfg.ws_url.is_empty() {
            cfg.ws_url = KALSHI_WS_URL.to_string();
        }
        
        // Load private key if credentials are provided
        let private_key = if let (Some(ref key_path), Some(_)) = (
            &cfg.kalshi_private_key_path,
            &cfg.kalshi_api_key_id,
        ) {
            match Self::load_private_key(key_path) {
                Ok(key) => {
                    info!(key_path = %key_path, "Loaded Kalshi private key");
                    Some(key)
                }
                Err(e) => {
                    error!(error = %e, key_path = %key_path, "Failed to load Kalshi private key");
                    None
                }
            }
        } else {
            warn!("Kalshi credentials not provided - authentication will fail");
            None
        };
        
        Self {
            config: cfg,
            market_mappings: HashMap::new(),
            private_key,
            ws_stream: None,
        }
    }

    /// Load RSA private key from PEM file
    /// Supports both PKCS#1 and PKCS#8 formats
    fn load_private_key(path: &str) -> Result<RsaPrivateKey> {
        let pem_data = fs::read_to_string(path)
            .with_context(|| format!("Failed to read private key file: {}", path))?;
        
        // Try PKCS#8 first (newer format)
        if let Ok(key) = RsaPrivateKey::from_pkcs8_pem(&pem_data) {
            return Ok(key);
        }
        
        // Fall back to PKCS#1 (older format, commonly used by Kalshi)
        RsaPrivateKey::from_pkcs1_pem(&pem_data)
            .with_context(|| "Failed to parse private key as PKCS#1 or PKCS#8 PEM. Make sure the file is a valid RSA private key.")
    }

    /// Generate authentication headers for Kalshi WebSocket
    fn create_auth_headers(&self) -> Result<HashMap<String, String>> {
        let api_key_id = self
            .config
            .kalshi_api_key_id
            .as_ref()
            .ok_or_else(|| anyhow!("Kalshi API key ID not configured"))?;
        
        let private_key = self
            .private_key
            .as_ref()
            .ok_or_else(|| anyhow!("Kalshi private key not loaded"))?;

        // Create timestamp (milliseconds)
        let timestamp = Utc::now().timestamp_millis().to_string();
        
        // Create message to sign: timestamp + "GET" + "/trade-api/ws/v2"
        let msg_string = format!("{}GET/trade-api/ws/v2", timestamp);
        
        // Sign using RSA-PSS with SHA256
        let signing_key = BlindedSigningKey::<Sha256>::new(private_key.clone());
        let mut rng = rand::thread_rng();
        let signature = signing_key.sign_with_rng(&mut rng, msg_string.as_bytes());
        let signature_b64 = general_purpose::STANDARD.encode(signature.to_bytes());

        let mut headers = HashMap::new();
        headers.insert("KALSHI-ACCESS-KEY".to_string(), api_key_id.clone());
        headers.insert("KALSHI-ACCESS-SIGNATURE".to_string(), signature_b64);
        headers.insert("KALSHI-ACCESS-TIMESTAMP".to_string(), timestamp.clone());
        
        debug!(
            api_key = %api_key_id,
            timestamp = %timestamp,
            "Generated Kalshi authentication headers"
        );

        Ok(headers)
    }

    /// Add a market mapping from Kalshi ticker to canonical ID
    pub fn add_market_mapping(&mut self, kalshi_ticker: &str, canonical_id: &str) {
        self.market_mappings
            .insert(kalshi_ticker.to_string(), canonical_id.to_string());
    }

    /// Get canonical market ID for a Kalshi ticker
    fn get_canonical_id(mappings: &HashMap<String, String>, kalshi_ticker: &str) -> String {
        mappings
            .get(kalshi_ticker)
            .cloned()
            .unwrap_or_else(|| kalshi_ticker.to_string())
    }

    /// Inject artificial latency for simulation
    async fn maybe_inject_latency(inject: bool, max_ms: u64) {
        if inject {
            let delay_ms = rand::thread_rng().gen_range(0..=max_ms);
            if delay_ms > 0 {
                sleep(Duration::from_millis(delay_ms)).await;
            }
        }
    }

    /// Convert Kalshi snapshot to MarketUpdate
    /// 
    /// For binary markets:
    /// - YES bids come directly from the `yes` array
    /// - YES asks are IMPLIED from NO bids: ask_price = 100 - no_bid_price
    /// 
    /// We normalize everything to the YES side for consistency.
    fn snapshot_to_update(
        mappings: &HashMap<String, String>,
        market_ticker: &str,
        yes_bids: &[[i64; 2]],
        no_bids: &[[i64; 2]],
        ts: Option<i64>,
    ) -> MarketUpdate {
        let event_ts = ts
            .and_then(|t| DateTime::from_timestamp_millis(t))
            .unwrap_or_else(Utc::now);

        // YES bids come directly from the yes array
        let bid_updates: Vec<PriceLevel> = yes_bids
            .iter()
            .map(|[price, qty]| PriceLevel {
                price: *price,
                quantity: *qty as f64,
            })
            .collect();

        // YES asks are IMPLIED from NO bids
        // If someone bids 40¢ for NO, that's equivalent to offering to sell YES at 60¢
        // ask_price = 100 - no_bid_price
        let ask_updates: Vec<PriceLevel> = no_bids
            .iter()
            .map(|[price, qty]| PriceLevel {
                price: 100 - *price, // Implied YES ask price
                quantity: *qty as f64,
            })
            .collect();

        debug!(
            ticker = %market_ticker,
            yes_bids = yes_bids.len(),
            implied_asks = ask_updates.len(),
            best_bid = ?yes_bids.last().map(|[p, _]| p),
            best_ask = ?no_bids.last().map(|[p, _]| 100 - p),
            "Processed Kalshi orderbook snapshot"
        );

        MarketUpdate {
            market_id: Self::get_canonical_id(mappings, market_ticker),
            exchange: Exchange::Kalshi,
            exchange_market_id: market_ticker.to_string(),
            update_type: UpdateType::Snapshot,
            bid_updates,
            ask_updates,
            event_timestamp: event_ts,
            system_timestamp: Utc::now(),
            sequence: None,
        }
    }

    /// Convert Kalshi delta to MarketUpdate
    /// 
    /// For binary markets:
    /// - YES side delta → direct bid update
    /// - NO side delta → implied ask update (price = 100 - delta_price)
    fn delta_to_update(
        mappings: &HashMap<String, String>,
        market_ticker: &str,
        price: i64,
        delta: i64,
        side: &str,
        ts: Option<i64>,
    ) -> MarketUpdate {
        let event_ts = ts
            .and_then(|t| DateTime::from_timestamp_millis(t))
            .unwrap_or_else(Utc::now);

        let (bid_updates, ask_updates) = if side == "yes" {
            // YES bid update - direct
            let level = PriceLevel {
                price,
                quantity: delta.max(0) as f64,
            };
            (vec![level], vec![])
        } else {
            // NO bid update - implies YES ask at (100 - price)
            let level = PriceLevel {
                price: 100 - price, // Implied YES ask price
                quantity: delta.max(0) as f64,
            };
            (vec![], vec![level])
        };

        debug!(
            ticker = %market_ticker,
            side = %side,
            raw_price = price,
            normalized_price = if side == "yes" { price } else { 100 - price },
            delta = delta,
            "Processed Kalshi delta"
        );

        MarketUpdate {
            market_id: Self::get_canonical_id(mappings, market_ticker),
            exchange: Exchange::Kalshi,
            exchange_market_id: market_ticker.to_string(),
            update_type: UpdateType::Delta,
            bid_updates,
            ask_updates,
            event_timestamp: event_ts,
            system_timestamp: Utc::now(),
            sequence: None,
        }
    }
}

#[async_trait]
impl MarketIngester for KalshiIngester {
    async fn connect(&mut self) -> Result<()> {
        info!(url = %self.config.ws_url, "Connecting to Kalshi WebSocket");

        // Create authentication headers
        let auth_headers = self.create_auth_headers()
            .context("Failed to create Kalshi authentication headers")?;

        // Convert to the format expected by tokio-tungstenite
        let request = self.config.ws_url.parse::<http::Uri>()
            .context("Failed to parse WebSocket URL")?;
        
        // Create request with headers
        let mut req_builder = http::Request::builder()
            .uri(&self.config.ws_url)
            .header("Host", request.authority().map(|a| a.as_str()).unwrap_or("api.elections.kalshi.com"));
        
        for (key, value) in auth_headers {
            req_builder = req_builder.header(&key, &value);
        }
        
        let req = req_builder.body(()).context("Failed to build request")?;

        let (ws_stream, response) = connect_async(req)
            .await
            .context("Failed to connect to Kalshi WebSocket")?;

        info!(status = ?response.status(), "Connected to Kalshi WebSocket with authentication");
        self.ws_stream = Some(ws_stream);
        Ok(())
    }

    async fn subscribe(&mut self, market_ids: Vec<String>) -> Result<()> {
        let ws = self
            .ws_stream
            .as_mut()
            .context("WebSocket not connected")?;

        let subscribe_msg = serde_json::json!({
            "type": "subscribe",
            "channels": ["orderbook_delta"],
            "market_tickers": market_ids
        });

        let msg_str = serde_json::to_string(&subscribe_msg)?;
        ws.send(Message::Text(msg_str.into())).await?;

        info!(markets = ?market_ids, "Subscribed to Kalshi orderbook_delta channel");
        Ok(())
    }

    async fn run(&mut self, tx: mpsc::Sender<MarketUpdate>) -> Result<()> {
        // Extract config values before borrowing ws_stream
        let inject_latency = self.config.inject_latency;
        let max_latency_ms = self.config.max_latency_ms;
        let mappings = self.market_mappings.clone();

        let ws = self
            .ws_stream
            .as_mut()
            .context("WebSocket not connected")?;

        info!("Starting Kalshi ingestion loop");

        while let Some(msg_result) = ws.next().await {
            match msg_result {
                Ok(Message::Text(text)) => {
                    // Inject latency before processing
                    Self::maybe_inject_latency(inject_latency, max_latency_ms).await;

                    match serde_json::from_str::<KalshiMessage>(&text) {
                        Ok(KalshiMessage::OrderbookSnapshot {
                            market_ticker,
                            yes,
                            no,
                            ts,
                        }) => {
                            debug!(ticker = %market_ticker, "Received Kalshi orderbook snapshot");
                            let update = Self::snapshot_to_update(
                                &mappings,
                                &market_ticker,
                                &yes,
                                &no,
                                ts,
                            );
                            if tx.send(update).await.is_err() {
                                warn!("Channel closed, stopping Kalshi ingester");
                                break;
                            }
                        }
                        Ok(KalshiMessage::OrderbookDelta {
                            market_ticker,
                            price,
                            delta,
                            side,
                            ts,
                        }) => {
                            debug!(ticker = %market_ticker, price, delta, side = %side, "Received Kalshi delta");
                            let update =
                                Self::delta_to_update(&mappings, &market_ticker, price, delta, &side, ts);
                            if tx.send(update).await.is_err() {
                                warn!("Channel closed, stopping Kalshi ingester");
                                break;
                            }
                        }
                        Ok(KalshiMessage::Subscribed { msg, .. }) => {
                            info!(message = %msg, "Kalshi subscription confirmed");
                        }
                        Ok(KalshiMessage::Error { msg, code }) => {
                            error!(message = %msg, code = ?code, "Kalshi error");
                        }
                        Ok(KalshiMessage::Unknown) => {
                            debug!(raw = %text, "Received unknown Kalshi message");
                        }
                        Err(e) => {
                            warn!(error = %e, raw = %text, "Failed to parse Kalshi message");
                        }
                        _ => {}
                    }
                }
                Ok(Message::Ping(data)) => {
                    debug!("Received ping, sending pong");
                    let _ = ws.send(Message::Pong(data)).await;
                }
                Ok(Message::Close(frame)) => {
                    info!(frame = ?frame, "Kalshi WebSocket closed");
                    break;
                }
                Err(e) => {
                    error!(error = %e, "Kalshi WebSocket error");
                    break;
                }
                _ => {}
            }
        }

        Ok(())
    }

    fn name(&self) -> &'static str {
        "Kalshi"
    }
}
