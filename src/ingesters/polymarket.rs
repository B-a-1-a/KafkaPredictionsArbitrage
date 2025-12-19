use crate::models::{Exchange, MarketUpdate, PriceLevel, UpdateType};
use crate::traits::{IngesterConfig, MarketIngester};
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{SinkExt, StreamExt};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

const POLYMARKET_WS_URL: &str = "wss://clob.polymarket.com/ws/market";

/// Polymarket WebSocket message types
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PolymarketMessage {
    /// Book channel message (snapshot or update)
    Book(BookMessage),
    /// Subscription confirmation
    Subscribed(SubscribedMessage),
    /// Error
    Error(ErrorMessage),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookMessage {
    #[serde(rename = "type")]
    pub msg_type: Option<String>,
    pub asset_id: String,
    #[serde(default)]
    pub market: Option<String>,
    #[serde(default)]
    pub bids: Vec<BookLevel>,
    #[serde(default)]
    pub asks: Vec<BookLevel>,
    #[serde(default)]
    pub timestamp: Option<i64>,
    #[serde(default)]
    pub hash: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscribedMessage {
    #[serde(rename = "type")]
    pub msg_type: String,
    #[serde(default)]
    pub channel: Option<String>,
    #[serde(default)]
    pub assets: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorMessage {
    pub error: String,
    #[serde(default)]
    pub code: Option<i32>,
}

/// Polymarket WebSocket ingester
pub struct PolymarketIngester {
    config: IngesterConfig,
    market_mappings: HashMap<String, String>, // polymarket_asset_id -> canonical_id
    ws_stream: Option<
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
    >,
    /// Track if we've received the initial dump for each asset
    initial_received: HashMap<String, bool>,
}

impl PolymarketIngester {
    pub fn new(config: IngesterConfig) -> Self {
        let mut cfg = config;
        if cfg.ws_url.is_empty() {
            cfg.ws_url = POLYMARKET_WS_URL.to_string();
        }
        Self {
            config: cfg,
            market_mappings: HashMap::new(),
            ws_stream: None,
            initial_received: HashMap::new(),
        }
    }

    /// Add a market mapping from Polymarket asset ID to canonical ID
    pub fn add_market_mapping(&mut self, asset_id: &str, canonical_id: &str) {
        self.market_mappings
            .insert(asset_id.to_string(), canonical_id.to_string());
    }

    /// Get canonical market ID for a Polymarket asset ID
    fn get_canonical_id(mappings: &HashMap<String, String>, asset_id: &str) -> String {
        mappings
            .get(asset_id)
            .cloned()
            .unwrap_or_else(|| asset_id.to_string())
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

    /// Parse price string to cents (e.g., "0.65" -> 65)
    fn parse_price_to_cents(price_str: &str) -> i64 {
        price_str
            .parse::<f64>()
            .map(|p| (p * 100.0).round() as i64)
            .unwrap_or(0)
    }

    /// Parse size string to f64
    fn parse_size(size_str: &str) -> f64 {
        size_str.parse::<f64>().unwrap_or(0.0)
    }

    /// Convert Polymarket book message to MarketUpdate
    fn book_to_update(
        mappings: &HashMap<String, String>,
        msg: &BookMessage,
        is_snapshot: bool,
    ) -> MarketUpdate {
        let event_ts = msg
            .timestamp
            .and_then(|t| DateTime::from_timestamp_millis(t))
            .unwrap_or_else(Utc::now);

        let bid_updates: Vec<PriceLevel> = msg
            .bids
            .iter()
            .map(|level| PriceLevel {
                price: Self::parse_price_to_cents(&level.price),
                quantity: Self::parse_size(&level.size),
            })
            .collect();

        let ask_updates: Vec<PriceLevel> = msg
            .asks
            .iter()
            .map(|level| PriceLevel {
                price: Self::parse_price_to_cents(&level.price),
                quantity: Self::parse_size(&level.size),
            })
            .collect();

        MarketUpdate {
            market_id: Self::get_canonical_id(mappings, &msg.asset_id),
            exchange: Exchange::Polymarket,
            exchange_market_id: msg.asset_id.clone(),
            update_type: if is_snapshot {
                UpdateType::Snapshot
            } else {
                UpdateType::Delta
            },
            bid_updates,
            ask_updates,
            event_timestamp: event_ts,
            system_timestamp: Utc::now(),
            sequence: None,
        }
    }
}

#[async_trait]
impl MarketIngester for PolymarketIngester {
    async fn connect(&mut self) -> Result<()> {
        info!(url = %self.config.ws_url, "Connecting to Polymarket WebSocket");

        let (ws_stream, response) = connect_async(&self.config.ws_url)
            .await
            .context("Failed to connect to Polymarket WebSocket")?;

        info!(status = ?response.status(), "Connected to Polymarket WebSocket");
        self.ws_stream = Some(ws_stream);
        Ok(())
    }

    async fn subscribe(&mut self, market_ids: Vec<String>) -> Result<()> {
        let ws = self
            .ws_stream
            .as_mut()
            .context("WebSocket not connected")?;

        // Initialize tracking for each asset
        for id in &market_ids {
            self.initial_received.insert(id.clone(), false);
        }

        // Subscribe to the book channel for each asset
        let subscribe_msg = serde_json::json!({
            "type": "subscribe",
            "channel": "book",
            "assets_ids": market_ids
        });

        let msg_str = serde_json::to_string(&subscribe_msg)?;
        ws.send(Message::Text(msg_str.into())).await?;

        info!(assets = ?market_ids, "Subscribed to Polymarket book channel");
        Ok(())
    }

    async fn run(&mut self, tx: mpsc::Sender<MarketUpdate>) -> Result<()> {
        // Extract config values before borrowing ws_stream
        let inject_latency = self.config.inject_latency;
        let max_latency_ms = self.config.max_latency_ms;
        let mappings = self.market_mappings.clone();
        let mut initial_received = self.initial_received.clone();

        let ws = self
            .ws_stream
            .as_mut()
            .context("WebSocket not connected")?;

        info!("Starting Polymarket ingestion loop");

        while let Some(msg_result) = ws.next().await {
            match msg_result {
                Ok(Message::Text(text)) => {
                    // Inject latency before processing
                    Self::maybe_inject_latency(inject_latency, max_latency_ms).await;

                    // Try to parse as a book message first
                    if let Ok(book_msg) = serde_json::from_str::<BookMessage>(&text) {
                        let is_initial = book_msg
                            .msg_type
                            .as_ref()
                            .map(|t| t == "initial_dump" || t == "book_snapshot")
                            .unwrap_or(false);

                        let asset_id = book_msg.asset_id.clone();

                        // Determine if this is a snapshot
                        let is_snapshot = is_initial
                            || !initial_received.get(&asset_id).copied().unwrap_or(false);

                        if is_snapshot {
                            initial_received.insert(asset_id.clone(), true);
                            debug!(asset_id = %asset_id, "Received Polymarket initial dump/snapshot");
                        } else {
                            debug!(asset_id = %asset_id, "Received Polymarket book update");
                        }

                        let update = Self::book_to_update(&mappings, &book_msg, is_snapshot);
                        if tx.send(update).await.is_err() {
                            warn!("Channel closed, stopping Polymarket ingester");
                            break;
                        }
                    } else if let Ok(subscribed) = serde_json::from_str::<SubscribedMessage>(&text) {
                        if subscribed.msg_type == "subscribed" {
                            info!(channel = ?subscribed.channel, "Polymarket subscription confirmed");
                        }
                    } else if let Ok(error) = serde_json::from_str::<ErrorMessage>(&text) {
                        error!(error = %error.error, code = ?error.code, "Polymarket error");
                    } else {
                        debug!(raw = %text, "Received unrecognized Polymarket message");
                    }
                }
                Ok(Message::Ping(data)) => {
                    debug!("Received ping, sending pong");
                    let _ = ws.send(Message::Pong(data)).await;
                }
                Ok(Message::Close(frame)) => {
                    info!(frame = ?frame, "Polymarket WebSocket closed");
                    break;
                }
                Err(e) => {
                    error!(error = %e, "Polymarket WebSocket error");
                    break;
                }
                _ => {}
            }
        }

        Ok(())
    }

    fn name(&self) -> &'static str {
        "Polymarket"
    }
}
