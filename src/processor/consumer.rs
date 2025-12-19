use crate::models::MarketUpdate;
use crate::processor::{AnalysisLogger, MarketState};
use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::TopicPartitionList;
use std::sync::Arc;
use tokio_stream::StreamExt;
use tracing::{debug, error, info, warn};

/// Arbitrage processor that consumes from Kafka and processes market updates
pub struct ArbitrageProcessor {
    consumer: StreamConsumer,
    state: Arc<MarketState>,
    logger: Option<AnalysisLogger>,
    topic: String,
}

impl ArbitrageProcessor {
    /// Create a new arbitrage processor
    pub fn new(
        brokers: &str,
        group_id: &str,
        topic: &str,
        state: Arc<MarketState>,
    ) -> Result<Self> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group_id)
            .set("enable.auto.commit", "true")
            .set("auto.commit.interval.ms", "1000")
            .set("auto.offset.reset", "latest")
            .set("fetch.min.bytes", "1")
            .set("fetch.wait.max.ms", "10")
            .set("session.timeout.ms", "30000")
            .set("heartbeat.interval.ms", "3000")
            .create()
            .context("Failed to create Kafka consumer")?;

        info!(
            brokers = %brokers,
            group_id = %group_id,
            topic = %topic,
            "Created arbitrage processor"
        );

        Ok(Self {
            consumer,
            state,
            logger: None,
            topic: topic.to_string(),
        })
    }

    /// Enable CSV logging for analysis
    pub fn with_logger(mut self, logger: AnalysisLogger) -> Self {
        self.logger = Some(logger);
        self
    }

    /// Subscribe to the topic and start processing
    pub async fn run(&mut self) -> Result<()> {
        // Subscribe to the topic
        let mut tpl = TopicPartitionList::new();
        tpl.add_topic_unassigned(&self.topic);
        self.consumer
            .subscribe(&[&self.topic])
            .context("Failed to subscribe to topic")?;

        info!(topic = %self.topic, "Starting arbitrage processor loop");

        let mut message_stream = self.consumer.stream();

        while let Some(message_result) = message_stream.next().await {
            match message_result {
                Ok(borrowed_message) => {
                    if let Some(payload) = borrowed_message.payload() {
                        match serde_json::from_slice::<MarketUpdate>(payload) {
                            Ok(update) => {
                                debug!(
                                    market_id = %update.market_id,
                                    exchange = ?update.exchange,
                                    partition = borrowed_message.partition(),
                                    offset = borrowed_message.offset(),
                                    "Processing market update"
                                );

                                // Process the update through the state machine
                                let (is_late, arb_opportunity) = self.state.process_update(&update);

                                // Log for analysis if logger is enabled
                                if let Some(ref mut logger) = self.logger {
                                    let arb_found = arb_opportunity.is_some();
                                    if let Err(e) = logger.log_update(&update, is_late, arb_found) {
                                        warn!(error = %e, "Failed to write analysis log");
                                    }
                                }

                                // Handle arbitrage opportunity
                                if let Some(arb) = arb_opportunity {
                                    self.handle_arbitrage(arb).await;
                                }
                            }
                            Err(e) => {
                                warn!(
                                    error = %e,
                                    partition = borrowed_message.partition(),
                                    offset = borrowed_message.offset(),
                                    "Failed to deserialize market update"
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error receiving message from Kafka");
                }
            }
        }

        info!("Arbitrage processor loop ended");
        Ok(())
    }

    /// Handle a detected arbitrage opportunity
    async fn handle_arbitrage(&self, arb: crate::models::ArbitrageOpportunity) {
        // In production, this would:
        // 1. Validate the opportunity is still valid
        // 2. Check available balance
        // 3. Execute trades atomically
        // 4. Log the result

        info!(
            market = %arb.market_id,
            buy = ?arb.buy_exchange,
            buy_price = arb.buy_price,
            sell = ?arb.sell_exchange,
            sell_price = arb.sell_price,
            spread = arb.spread_cents,
            profitable = arb.is_profitable(),
            "ARBITRAGE ALERT"
        );
    }

    /// Get a reference to the market state
    pub fn state(&self) -> &Arc<MarketState> {
        &self.state
    }

    /// Get current statistics
    pub fn stats(&self) -> ProcessorStats {
        let state_stats = self.state.stats();
        ProcessorStats {
            markets_tracked: state_stats.market_count,
            high_watermark: state_stats.high_watermark,
        }
    }
}

/// Statistics about processor operation
#[derive(Debug, Clone)]
pub struct ProcessorStats {
    pub markets_tracked: usize,
    pub high_watermark: chrono::DateTime<chrono::Utc>,
}

