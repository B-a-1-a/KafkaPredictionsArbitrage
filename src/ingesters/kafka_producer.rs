use crate::models::MarketUpdate;
use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use std::time::Duration;
use tracing::{debug, error, info};

/// Kafka producer handle for pushing market updates
#[derive(Clone)]
pub struct KafkaProducerHandle {
    producer: FutureProducer,
    topic: String,
}

impl KafkaProducerHandle {
    /// Create a new Kafka producer
    pub fn new(brokers: &str, topic: &str) -> Result<Self> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("message.timeout.ms", "5000")
            .set("queue.buffering.max.messages", "100000")
            .set("queue.buffering.max.kbytes", "1048576") // 1GB
            .set("batch.num.messages", "10000")
            .set("linger.ms", "5")
            .set("compression.type", "lz4")
            .set("acks", "1") // Leader acknowledgment only for lower latency
            .create()
            .context("Failed to create Kafka producer")?;

        info!(brokers = %brokers, topic = %topic, "Created Kafka producer");

        Ok(Self {
            producer,
            topic: topic.to_string(),
        })
    }

    /// Send a market update to Kafka
    /// Uses the market_id as the partition key for consistent routing
    pub async fn send(&self, update: &MarketUpdate) -> Result<()> {
        let payload = serde_json::to_string(update)
            .context("Failed to serialize MarketUpdate")?;

        let key = &update.market_id;

        let record = FutureRecord::to(&self.topic)
            .key(key)
            .payload(&payload);

        match self.producer.send(record, Duration::from_secs(5)).await {
            Ok((partition, offset)) => {
                debug!(
                    market_id = %update.market_id,
                    exchange = ?update.exchange,
                    partition = partition,
                    offset = offset,
                    "Sent market update to Kafka"
                );
                Ok(())
            }
            Err((err, _)) => {
                error!(
                    error = %err,
                    market_id = %update.market_id,
                    "Failed to send market update to Kafka"
                );
                Err(err.into())
            }
        }
    }

    /// Flush pending messages
    pub fn flush(&self, timeout: Duration) -> Result<()> {
        self.producer.flush(timeout)
            .context("Failed to flush Kafka producer")
    }
}

