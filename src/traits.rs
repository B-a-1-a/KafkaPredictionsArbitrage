use crate::models::MarketUpdate;
use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::mpsc;

/// Trait for market data ingesters (WebSocket clients)
#[async_trait]
pub trait MarketIngester: Send + Sync {
    /// Connect to the exchange WebSocket endpoint
    async fn connect(&mut self) -> Result<()>;

    /// Subscribe to specific markets/assets
    async fn subscribe(&mut self, market_ids: Vec<String>) -> Result<()>;

    /// Run the ingestion loop, sending updates to the provided channel
    async fn run(&mut self, tx: mpsc::Sender<MarketUpdate>) -> Result<()>;

    /// Get the name of this ingester (for logging)
    fn name(&self) -> &'static str;
}

/// Configuration for an ingester
#[derive(Debug, Clone)]
pub struct IngesterConfig {
    /// WebSocket endpoint URL
    pub ws_url: String,
    /// Whether to inject artificial latency for simulation
    pub inject_latency: bool,
    /// Maximum latency to inject in milliseconds (0-max_latency_ms range)
    pub max_latency_ms: u64,
    /// Reconnection delay in milliseconds
    pub reconnect_delay_ms: u64,
    /// Maximum reconnection attempts before giving up
    pub max_reconnect_attempts: u32,
    /// Kalshi API key ID (optional)
    pub kalshi_api_key_id: Option<String>,
    /// Kalshi private key path (optional)
    pub kalshi_private_key_path: Option<String>,
}

impl Default for IngesterConfig {
    fn default() -> Self {
        Self {
            ws_url: String::new(),
            inject_latency: false,
            max_latency_ms: 50,
            reconnect_delay_ms: 1000,
            max_reconnect_attempts: 10,
            kalshi_api_key_id: None,
            kalshi_private_key_path: None,
        }
    }
}

/// Market mapping configuration for normalizing exchange-specific IDs
#[derive(Debug, Clone)]
pub struct MarketMapping {
    /// Canonical market ID (used as Kafka partition key)
    pub canonical_id: String,
    /// Kalshi ticker/market ID
    pub kalshi_id: Option<String>,
    /// Polymarket asset ID (condition ID)
    pub polymarket_id: Option<String>,
}

impl MarketMapping {
    pub fn new(canonical_id: impl Into<String>) -> Self {
        Self {
            canonical_id: canonical_id.into(),
            kalshi_id: None,
            polymarket_id: None,
        }
    }

    pub fn with_kalshi(mut self, id: impl Into<String>) -> Self {
        self.kalshi_id = Some(id.into());
        self
    }

    pub fn with_polymarket(mut self, id: impl Into<String>) -> Self {
        self.polymarket_id = Some(id.into());
        self
    }
}

