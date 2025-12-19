use anyhow::{Context, Result};
use kafka_predictions_arbitrage::ingesters::{KafkaProducerHandle, KalshiIngester, PolymarketIngester};
use kafka_predictions_arbitrage::models::MarketUpdate;
use kafka_predictions_arbitrage::processor::{AnalysisLogger, ArbitrageProcessor, MarketState};
use kafka_predictions_arbitrage::traits::{IngesterConfig, MarketIngester};
use std::env;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tracing::{error, info, warn, Level};
use tracing_subscriber::FmtSubscriber;

/// Kafka broker address (for local Redpanda cluster)
const KAFKA_BROKERS: &str = "localhost:19092,localhost:29092,localhost:39092";
/// Kafka topic for market events
const MARKET_EVENTS_TOPIC: &str = "market_events";
/// Consumer group ID
const CONSUMER_GROUP: &str = "arbitrage-processor";
/// Bounded channel capacity for backpressure
const CHANNEL_CAPACITY: usize = 10_000;
/// Path to analysis log
const ANALYSIS_LOG_PATH: &str = "arbitrage_analysis.csv";

/// Configuration for the application
#[derive(Debug, Clone)]
pub struct AppConfig {
    /// Kafka broker addresses
    pub kafka_brokers: String,
    /// Kafka topic for market events
    pub market_events_topic: String,
    /// Consumer group ID
    pub consumer_group: String,
    /// Enable latency injection for simulation
    pub inject_latency: bool,
    /// Maximum injected latency in milliseconds
    pub max_latency_ms: u64,
    /// Enable analysis logging
    pub enable_logging: bool,
    /// Path to analysis log file
    pub log_path: String,
    /// Lateness threshold in milliseconds
    pub lateness_threshold_ms: i64,
    /// Join window in milliseconds
    pub join_window_ms: i64,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            kafka_brokers: KAFKA_BROKERS.to_string(),
            market_events_topic: MARKET_EVENTS_TOPIC.to_string(),
            consumer_group: CONSUMER_GROUP.to_string(),
            inject_latency: true,
            max_latency_ms: 50,
            enable_logging: true,
            log_path: ANALYSIS_LOG_PATH.to_string(),
            lateness_threshold_ms: 200,
            join_window_ms: 100,
        }
    }
}

impl AppConfig {
    /// Load configuration from environment variables
    fn from_env() -> Result<Self> {
        Ok(Self {
            kafka_brokers: env::var("KAFKA_BROKERS")
                .unwrap_or_else(|_| KAFKA_BROKERS.to_string()),
            market_events_topic: env::var("MARKET_EVENTS_TOPIC")
                .unwrap_or_else(|_| MARKET_EVENTS_TOPIC.to_string()),
            consumer_group: env::var("CONSUMER_GROUP")
                .unwrap_or_else(|_| CONSUMER_GROUP.to_string()),
            inject_latency: env::var("INJECT_LATENCY")
                .unwrap_or_else(|_| "true".to_string())
                .parse()
                .unwrap_or(true),
            max_latency_ms: env::var("MAX_LATENCY_MS")
                .unwrap_or_else(|_| "50".to_string())
                .parse()
                .unwrap_or(50),
            enable_logging: env::var("ENABLE_LOGGING")
                .unwrap_or_else(|_| "true".to_string())
                .parse()
                .unwrap_or(true),
            log_path: env::var("LOG_PATH")
                .unwrap_or_else(|_| ANALYSIS_LOG_PATH.to_string()),
            lateness_threshold_ms: env::var("LATENESS_THRESHOLD_MS")
                .unwrap_or_else(|_| "200".to_string())
                .parse()
                .unwrap_or(200),
            join_window_ms: env::var("JOIN_WINDOW_MS")
                .unwrap_or_else(|_| "100".to_string())
                .parse()
                .unwrap_or(100),
        })
    }
}

/// Run the ingestion pipeline for a specific ingester with retry logic
async fn run_ingester_with_retry<I: MarketIngester>(
    ingester: &mut I,
    kafka_producer: KafkaProducerHandle,
    market_ids: Vec<String>,
    name: &str,
) -> Result<()> {
    info!(ingester = %name, "Starting ingester");

    if market_ids.is_empty() {
        warn!(ingester = %name, "No markets configured for this ingester, skipping");
        // Sleep forever to prevent busy loop
        loop {
            sleep(Duration::from_secs(3600)).await;
        }
    }

    // Connect to the exchange
    ingester.connect().await.context(format!("Failed to connect to {}", name))?;

    // Subscribe to markets
    ingester.subscribe(market_ids).await.context(format!("Failed to subscribe on {}", name))?;

    // Create a bounded channel for backpressure between WS reader and Kafka producer
    let (tx, mut rx) = mpsc::channel::<MarketUpdate>(CHANNEL_CAPACITY);

    // Spawn the producer task
    let producer_handle = tokio::spawn(async move {
        while let Some(update) = rx.recv().await {
            if let Err(e) = kafka_producer.send(&update).await {
                error!(error = %e, "Failed to send update to Kafka");
            }
        }
    });

    // Run the ingester (this will send updates through tx)
    ingester.run(tx).await?;

    // Wait for producer to finish
    producer_handle.await?;

    info!(ingester = %name, "Ingester stopped");
    Ok(())
}

/// Run the ingestion pipeline for a specific ingester (legacy, for compatibility)
#[allow(dead_code)]
async fn run_ingester<I: MarketIngester>(
    mut ingester: I,
    kafka_producer: KafkaProducerHandle,
    market_ids: Vec<String>,
) -> Result<()> {
    let name = ingester.name();
    run_ingester_with_retry(&mut ingester, kafka_producer, market_ids, name).await
}

/// Run the arbitrage processor
async fn run_processor(config: &AppConfig) -> Result<()> {
    info!("Starting arbitrage processor");

    // Create the shared market state
    let state = Arc::new(MarketState::with_config(
        config.lateness_threshold_ms,
        config.join_window_ms,
    ));

    // Create the processor
    let mut processor = ArbitrageProcessor::new(
        &config.kafka_brokers,
        &config.consumer_group,
        &config.market_events_topic,
        state,
    )?;

    // Add logger if enabled
    if config.enable_logging {
        let logger = AnalysisLogger::new(&config.log_path)?;
        processor = processor.with_logger(logger);
    }

    // Run the processor
    processor.run().await?;

    info!("Arbitrage processor stopped");
    Ok(())
}

/// Market mapping from environment variables
/// Format: CANONICAL_ID|KALSHI_TICKER|POLYMARKET_ASSET_ID
fn load_market_mappings_from_env() -> Result<Vec<(String, Option<String>, Option<String>)>> {
    let markets_env = env::var("MARKETS").context("MARKETS environment variable not set. Please copy .env.example to .env and configure your markets.")?;
    
    let mut mappings = Vec::new();
    
    for line in markets_env.split(',') {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        
        let parts: Vec<&str> = line.split('|').collect();
        if parts.len() != 3 {
            warn!(line = %line, "Invalid market mapping format, skipping. Expected: CANONICAL_ID|KALSHI_TICKER|POLYMARKET_ASSET_ID");
            continue;
        }
        
        let canonical_id = parts[0].trim().to_string();
        let kalshi_ticker = if parts[1].trim().is_empty() {
            None
        } else {
            Some(parts[1].trim().to_string())
        };
        let polymarket_asset_id = if parts[2].trim().is_empty() {
            None
        } else {
            Some(parts[2].trim().to_string())
        };
        
        if kalshi_ticker.is_none() && polymarket_asset_id.is_none() {
            warn!(canonical_id = %canonical_id, "Market has no tickers for either exchange, skipping");
            continue;
        }
        
        info!(
            canonical_id = %canonical_id,
            kalshi = ?kalshi_ticker,
            polymarket = ?polymarket_asset_id,
            "Loaded market mapping"
        );
        
        mappings.push((canonical_id, kalshi_ticker, polymarket_asset_id));
    }
    
    if mappings.is_empty() {
        anyhow::bail!("No valid market mappings found in MARKETS environment variable");
    }
    
    Ok(mappings)
}

/// Example market mappings for demonstration (used as fallback)
fn get_example_market_mappings() -> Vec<(String, Option<String>, Option<String>)> {
    // Format: (canonical_id, kalshi_ticker, polymarket_asset_id)
    warn!("Using example market mappings. Configure real markets in .env file!");
    vec![
        (
            "BTC-2025".to_string(),
            Some("BTCUSD-25DEC31".to_string()),
            Some("0x1234...".to_string()),
        ),
        (
            "ELECTION-2024".to_string(),
            Some("PRES-2024-DEM".to_string()),
            Some("0x5678...".to_string()),
        ),
    ]
}

#[tokio::main]
async fn main() -> Result<()> {
    // Load environment variables from .env file
    if let Err(e) = dotenvy::dotenv() {
        eprintln!("Warning: Could not load .env file: {}. Using defaults and environment variables.", e);
    }

    // Initialize logging
    FmtSubscriber::builder()
        .with_max_level(Level::INFO)
        .with_target(true)
        .with_thread_ids(true)
        .with_file(true)
        .with_line_number(true)
        .init();

    info!("Starting Kafka Predictions Arbitrage System");

    // Load configuration
    let config = AppConfig::from_env()?;
    info!(config = ?config, "Loaded configuration");

    // Get market mappings from environment or use examples
    let mappings = match load_market_mappings_from_env() {
        Ok(m) => m,
        Err(e) => {
            warn!(error = %e, "Failed to load market mappings from environment, using examples");
            get_example_market_mappings()
        }
    };

    // Create Kafka producer
    let kafka_producer = KafkaProducerHandle::new(
        &config.kafka_brokers,
        &config.market_events_topic,
    )?;

    // Create ingester configurations
    let ingester_config = IngesterConfig {
        inject_latency: config.inject_latency,
        max_latency_ms: config.max_latency_ms,
        kalshi_api_key_id: env::var("KALSHI_API_KEY_ID").ok(),
        kalshi_private_key_path: env::var("KALSHI_PRIVATE_KEY_PATH").ok(),
        ..Default::default()
    };

    // Collect market mappings for each exchange
    // Format: Vec<(exchange_market_id, canonical_id)>
    let mut kalshi_mappings: Vec<(String, String)> = Vec::new();
    let mut poly_mappings: Vec<(String, String)> = Vec::new();
    
    for (canonical, kalshi_id, poly_id) in &mappings {
        if let Some(kid) = kalshi_id {
            kalshi_mappings.push((kid.clone(), canonical.clone()));
        }
        if let Some(pid) = poly_id {
            poly_mappings.push((pid.clone(), canonical.clone()));
        }
    }

    info!(
        kalshi_markets = kalshi_mappings.len(),
        poly_markets = poly_mappings.len(),
        "Configured market mappings"
    );

    // Spawn tasks - each ingester runs independently
    // If one fails, the others continue running
    let kalshi_producer = kafka_producer.clone();
    let kalshi_config = ingester_config.clone();
    let kalshi_handle = tokio::spawn(async move {
        loop {
            // Create fresh ingester with mappings on each retry
            let mut ingester = KalshiIngester::new(kalshi_config.clone());
            let mut market_ids = Vec::new();
            for (exchange_id, canonical_id) in &kalshi_mappings {
                ingester.add_market_mapping(exchange_id, canonical_id);
                market_ids.push(exchange_id.clone());
            }
            
            match run_ingester_with_retry(
                &mut ingester,
                kalshi_producer.clone(),
                market_ids,
                "Kalshi",
            ).await {
                Ok(_) => break,
                Err(e) => {
                    error!(error = %e, "Kalshi ingester failed, retrying in 5 seconds...");
                    sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });

    let poly_producer = kafka_producer.clone();
    let poly_config = ingester_config.clone();
    let poly_handle = tokio::spawn(async move {
        loop {
            // Create fresh ingester with mappings on each retry
            let mut ingester = PolymarketIngester::new(poly_config.clone());
            let mut market_ids = Vec::new();
            for (exchange_id, canonical_id) in &poly_mappings {
                ingester.add_market_mapping(exchange_id, canonical_id);
                market_ids.push(exchange_id.clone());
            }
            
            match run_ingester_with_retry(
                &mut ingester,
                poly_producer.clone(),
                market_ids,
                "Polymarket",
            ).await {
                Ok(_) => break,
                Err(e) => {
                    error!(error = %e, "Polymarket ingester failed, retrying in 5 seconds...");
                    sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });

    let processor_config = config.clone();
    let processor_handle = tokio::spawn(async move {
        if let Err(e) = run_processor(&processor_config).await {
            error!(error = %e, "Arbitrage processor failed");
        }
    });

    // Wait for shutdown signal - individual ingester failures don't stop the system
    info!("All components started. Press Ctrl+C to stop.");
    info!("Note: Individual ingester failures will retry automatically.");
    
    tokio::signal::ctrl_c().await?;
    info!("Received shutdown signal, shutting down...");
    
    // Abort all tasks
    kalshi_handle.abort();
    poly_handle.abort();
    processor_handle.abort();

    info!("Shutdown complete.");
    Ok(())
}

/// Simulation mode - generates synthetic market data for testing
pub mod simulation {
    use super::*;
    use chrono::Utc;
    use rand::Rng;
    use tokio::time::{interval, Duration};
    use kafka_predictions_arbitrage::models::{Exchange, PriceLevel, UpdateType};

    /// Generate synthetic market updates for testing
    pub async fn run_simulation(
        kafka_producer: KafkaProducerHandle,
        market_id: &str,
        updates_per_second: u32,
    ) -> Result<()> {
        let mut interval = interval(Duration::from_millis(1000 / updates_per_second as u64));
        let mut rng = rand::thread_rng();
        let mut kalshi_price = 50i64;
        let mut poly_price = 50i64;

        loop {
            interval.tick().await;

            // Randomly choose which exchange to update
            let exchange = if rng.gen_bool(0.5) {
                Exchange::Kalshi
            } else {
                Exchange::Polymarket
            };

            // Random walk price
            let price = match exchange {
                Exchange::Kalshi => {
                    kalshi_price += rng.gen_range(-2..=2);
                    kalshi_price = kalshi_price.clamp(1, 99);
                    kalshi_price
                }
                Exchange::Polymarket => {
                    poly_price += rng.gen_range(-2..=2);
                    poly_price = poly_price.clamp(1, 99);
                    poly_price
                }
            };

            let update = MarketUpdate {
                market_id: market_id.to_string(),
                exchange,
                exchange_market_id: format!("{}-{:?}", market_id, exchange),
                update_type: UpdateType::Delta,
                bid_updates: vec![PriceLevel {
                    price,
                    quantity: rng.gen_range(10.0..1000.0),
                }],
                ask_updates: vec![PriceLevel {
                    price: price + rng.gen_range(1..5),
                    quantity: rng.gen_range(10.0..1000.0),
                }],
                event_timestamp: Utc::now(),
                system_timestamp: Utc::now(),
                sequence: None,
            };

            if let Err(e) = kafka_producer.send(&update).await {
                error!(error = %e, "Failed to send simulated update");
            }
        }
    }
}

