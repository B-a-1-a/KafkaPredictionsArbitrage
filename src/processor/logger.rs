use crate::models::{AnalysisLogRecord, MarketUpdate};
use anyhow::{Context, Result};
use csv::Writer;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Mutex;
use tracing::info;

/// CSV logger for arbitrage analysis
pub struct AnalysisLogger {
    writer: Mutex<Writer<File>>,
}

impl AnalysisLogger {
    /// Create a new analysis logger that writes to the specified file
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        
        // Check if file exists to determine if we need to write headers
        let file_exists = path.exists();
        
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .context("Failed to open analysis log file")?;

        let mut writer = Writer::from_writer(file);

        // Write header if new file
        if !file_exists {
            writer
                .write_record([
                    "exchange",
                    "market_id",
                    "event_ts",
                    "system_arrival_ts",
                    "latency_ms",
                    "arb_found_bool",
                ])
                .context("Failed to write CSV header")?;
            writer.flush()?;
        }

        info!(path = %path.display(), "Initialized analysis logger");

        Ok(Self {
            writer: Mutex::new(writer),
        })
    }

    /// Log a market update for analysis
    pub fn log_update(
        &self,
        update: &MarketUpdate,
        _is_late: bool,
        arb_found: bool,
    ) -> Result<()> {
        let record = AnalysisLogRecord::new(
            update.exchange,
            &update.market_id,
            update.event_timestamp,
            update.system_timestamp,
            arb_found,
        );

        let mut writer = self.writer.lock().unwrap();
        
        writer
            .write_record([
                &record.exchange,
                &record.market_id,
                &record.event_ts,
                &record.system_arrival_ts,
                &record.latency_ms.to_string(),
                &record.arb_found_bool.to_string(),
            ])
            .context("Failed to write analysis record")?;

        // Flush periodically (every write for now, can be optimized)
        writer.flush()?;

        Ok(())
    }

    /// Flush any buffered writes
    pub fn flush(&self) -> Result<()> {
        let mut writer = self.writer.lock().unwrap();
        writer.flush().context("Failed to flush analysis log")
    }
}

/// Builder for AnalysisLogger with optional configuration
pub struct AnalysisLoggerBuilder {
    path: String,
    include_late_arrivals: bool,
}

impl AnalysisLoggerBuilder {
    pub fn new(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            include_late_arrivals: true,
        }
    }

    pub fn include_late_arrivals(mut self, include: bool) -> Self {
        self.include_late_arrivals = include;
        self
    }

    pub fn build(self) -> Result<AnalysisLogger> {
        AnalysisLogger::new(&self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{Exchange, PriceLevel, UpdateType};
    use chrono::Utc;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn test_logger_creates_file_with_headers() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("test_log.csv");

        let _logger = AnalysisLogger::new(&path).unwrap();

        let contents = fs::read_to_string(&path).unwrap();
        assert!(contents.contains("exchange,market_id,event_ts,system_arrival_ts,latency_ms,arb_found_bool"));
    }

    #[test]
    fn test_logger_writes_records() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("test_log.csv");

        let logger = AnalysisLogger::new(&path).unwrap();

        let update = MarketUpdate {
            market_id: "TEST-MARKET".to_string(),
            exchange: Exchange::Kalshi,
            exchange_market_id: "KALSHI-TEST".to_string(),
            update_type: UpdateType::Snapshot,
            bid_updates: vec![PriceLevel {
                price: 50,
                quantity: 100.0,
            }],
            ask_updates: vec![],
            event_timestamp: Utc::now(),
            system_timestamp: Utc::now(),
            sequence: None,
        };

        logger.log_update(&update, false, true).unwrap();
        logger.flush().unwrap();

        let contents = fs::read_to_string(&path).unwrap();
        assert!(contents.contains("kalshi"));
        assert!(contents.contains("TEST-MARKET"));
        assert!(contents.contains("true")); // arb_found
    }
}

