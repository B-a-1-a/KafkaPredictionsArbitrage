use crate::models::{ArbitrageOpportunity, CanonicalMarketId, MarketPair, MarketUpdate};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Thread-safe market state manager using DashMap
pub struct MarketState {
    /// Market states indexed by canonical market ID
    markets: DashMap<CanonicalMarketId, MarketPair>,
    /// High watermark timestamp (in milliseconds since epoch)
    high_watermark: AtomicI64,
    /// Lateness threshold in milliseconds
    lateness_threshold_ms: i64,
    /// Window size for stream-stream join in milliseconds
    join_window_ms: i64,
}

impl MarketState {
    /// Create a new MarketState with default thresholds
    pub fn new() -> Self {
        Self::with_config(200, 100) // 200ms lateness, 100ms join window
    }

    /// Create a new MarketState with custom configuration
    pub fn with_config(lateness_threshold_ms: i64, join_window_ms: i64) -> Self {
        info!(
            lateness_threshold_ms,
            join_window_ms,
            "Initialized MarketState"
        );
        Self {
            markets: DashMap::new(),
            high_watermark: AtomicI64::new(0),
            lateness_threshold_ms,
            join_window_ms,
        }
    }

    /// Update the high watermark if the new timestamp is higher
    fn update_watermark(&self, event_ts: DateTime<Utc>) {
        let ts_ms = event_ts.timestamp_millis();
        self.high_watermark.fetch_max(ts_ms, Ordering::SeqCst);
    }

    /// Get the current high watermark
    pub fn get_watermark(&self) -> DateTime<Utc> {
        let ts_ms = self.high_watermark.load(Ordering::SeqCst);
        DateTime::from_timestamp_millis(ts_ms).unwrap_or_else(Utc::now)
    }

    /// Check if a message is considered "late"
    pub fn is_late(&self, event_ts: DateTime<Utc>) -> bool {
        let watermark = self.high_watermark.load(Ordering::SeqCst);
        let event_ms = event_ts.timestamp_millis();
        let threshold = watermark - self.lateness_threshold_ms;
        
        if event_ms < threshold {
            debug!(
                event_ts = %event_ts,
                watermark_ts = %DateTime::from_timestamp_millis(watermark).unwrap_or_else(Utc::now),
                threshold_ms = self.lateness_threshold_ms,
                "Late arrival detected"
            );
            true
        } else {
            false
        }
    }

    /// Process an update and check for arbitrage opportunities
    /// Returns (is_late, Option<ArbitrageOpportunity>)
    pub fn process_update(&self, update: &MarketUpdate) -> (bool, Option<ArbitrageOpportunity>) {
        let is_late = self.is_late(update.event_timestamp);
        
        if is_late {
            warn!(
                market_id = %update.market_id,
                exchange = ?update.exchange,
                event_ts = %update.event_timestamp,
                "Excluding late arrival from arbitrage calculation"
            );
            return (true, None);
        }

        // Update the watermark
        self.update_watermark(update.event_timestamp);

        // Get or create the market pair
        let mut market_pair = self
            .markets
            .entry(update.market_id.clone())
            .or_insert_with(MarketPair::new);

        // Update the appropriate order book
        market_pair.update(update.exchange, update);

        // Check if we have recent data from both exchanges for windowed join
        if !market_pair.has_recent_data(self.join_window_ms) {
            debug!(
                market_id = %update.market_id,
                "Missing recent data from one or both exchanges within join window"
            );
            return (false, None);
        }

        // Check for arbitrage
        let arb = market_pair.check_arbitrage(&update.market_id);
        
        if let Some(ref opportunity) = arb {
            info!(
                market_id = %opportunity.market_id,
                buy_exchange = ?opportunity.buy_exchange,
                buy_price = opportunity.buy_price,
                sell_exchange = ?opportunity.sell_exchange,
                sell_price = opportunity.sell_price,
                spread = opportunity.spread_cents,
                "Arbitrage opportunity detected!"
            );
        }

        (false, arb)
    }

    /// Get the current state of a market
    pub fn get_market(&self, market_id: &str) -> Option<MarketPair> {
        self.markets.get(market_id).map(|r| r.clone())
    }

    /// Get all market IDs being tracked
    pub fn market_ids(&self) -> Vec<CanonicalMarketId> {
        self.markets.iter().map(|r| r.key().clone()).collect()
    }

    /// Get statistics about the current state
    pub fn stats(&self) -> StateStats {
        let market_count = self.markets.len();
        let watermark = self.get_watermark();
        
        StateStats {
            market_count,
            high_watermark: watermark,
        }
    }
}

impl Default for MarketState {
    fn default() -> Self {
        Self::new()
    }
}

/// Statistics about the market state
#[derive(Debug, Clone)]
pub struct StateStats {
    pub market_count: usize,
    pub high_watermark: DateTime<Utc>,
}

/// Thread-safe wrapper for MarketState
pub type SharedMarketState = Arc<MarketState>;

/// Create a new shared market state
pub fn create_shared_state() -> SharedMarketState {
    Arc::new(MarketState::new())
}

/// Create a new shared market state with custom configuration
pub fn create_shared_state_with_config(
    lateness_threshold_ms: i64,
    join_window_ms: i64,
) -> SharedMarketState {
    Arc::new(MarketState::with_config(lateness_threshold_ms, join_window_ms))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::{Exchange, PriceLevel, UpdateType};
    use chrono::Duration;

    fn create_test_update(
        market_id: &str,
        exchange: Exchange,
        bid_price: i64,
        ask_price: i64,
        event_ts: DateTime<Utc>,
    ) -> MarketUpdate {
        MarketUpdate {
            market_id: market_id.to_string(),
            exchange,
            exchange_market_id: format!("{}-{:?}", market_id, exchange),
            update_type: UpdateType::Snapshot,
            bid_updates: vec![PriceLevel {
                price: bid_price,
                quantity: 100.0,
            }],
            ask_updates: vec![PriceLevel {
                price: ask_price,
                quantity: 100.0,
            }],
            event_timestamp: event_ts,
            system_timestamp: Utc::now(),
            sequence: None,
        }
    }

    #[test]
    fn test_late_arrival_detection() {
        let state = MarketState::with_config(200, 100);
        let now = Utc::now();

        // First update sets the watermark
        let update1 = create_test_update("TEST", Exchange::Kalshi, 50, 52, now);
        let (is_late, _) = state.process_update(&update1);
        assert!(!is_late);

        // Update 100ms in the future advances watermark
        let future_update = create_test_update(
            "TEST",
            Exchange::Polymarket,
            48,
            50,
            now + Duration::milliseconds(100),
        );
        let (is_late, _) = state.process_update(&future_update);
        assert!(!is_late);

        // Update 300ms in the past should be late (watermark - 200ms threshold)
        let late_update = create_test_update(
            "TEST",
            Exchange::Kalshi,
            49,
            51,
            now - Duration::milliseconds(150),
        );
        let (is_late, _) = state.process_update(&late_update);
        assert!(is_late);
    }

    #[test]
    fn test_arbitrage_detection() {
        let state = MarketState::with_config(200, 1000); // 1 second window for test
        let now = Utc::now();

        // Kalshi: bid 55, ask 57
        let kalshi = create_test_update("TEST", Exchange::Kalshi, 55, 57, now);
        let (_, arb) = state.process_update(&kalshi);
        assert!(arb.is_none()); // No polymarket data yet

        // Polymarket: bid 52, ask 53 (Kalshi bid 55 > Poly ask 53 = arbitrage!)
        let poly = create_test_update(
            "TEST",
            Exchange::Polymarket,
            52,
            53,
            now + Duration::milliseconds(10),
        );
        let (_, arb) = state.process_update(&poly);
        
        assert!(arb.is_some());
        let arb = arb.unwrap();
        assert_eq!(arb.spread_cents, 2); // 55 - 53 = 2
        assert!(arb.is_profitable());
    }
}

