use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Canonical market identifier used for partition key routing.
/// Ensures updates for the same asset from different exchanges land on the same partition.
pub type CanonicalMarketId = String;

/// Source exchange identifier
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Exchange {
    Kalshi,
    Polymarket,
}

impl std::fmt::Display for Exchange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Exchange::Kalshi => write!(f, "kalshi"),
            Exchange::Polymarket => write!(f, "polymarket"),
        }
    }
}

/// A single price level in the order book
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceLevel {
    /// Price in cents (e.g., 65 = $0.65)
    pub price: i64,
    /// Quantity available at this price level
    pub quantity: f64,
}

/// Order book state for a single side (bids or asks)
/// Uses BTreeMap to keep prices sorted
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrderBookSide {
    /// Price -> Quantity mapping, sorted by price
    /// For bids: highest price first (use Reverse ordering when iterating)
    /// For asks: lowest price first (natural ordering)
    pub levels: BTreeMap<i64, f64>,
}

impl OrderBookSide {
    pub fn new() -> Self {
        Self {
            levels: BTreeMap::new(),
        }
    }

    /// Update a price level. If quantity is 0, remove the level.
    pub fn update(&mut self, price: i64, quantity: f64) {
        if quantity <= 0.0 {
            self.levels.remove(&price);
        } else {
            self.levels.insert(price, quantity);
        }
    }

    /// Get the best bid (highest price)
    pub fn best_bid(&self) -> Option<(i64, f64)> {
        self.levels.iter().next_back().map(|(&p, &q)| (p, q))
    }

    /// Get the best ask (lowest price)
    pub fn best_ask(&self) -> Option<(i64, f64)> {
        self.levels.iter().next().map(|(&p, &q)| (p, q))
    }

    /// Clear all levels
    pub fn clear(&mut self) {
        self.levels.clear();
    }

    /// Apply a snapshot (replace all levels)
    pub fn apply_snapshot(&mut self, levels: Vec<PriceLevel>) {
        self.clear();
        for level in levels {
            self.update(level.price, level.quantity);
        }
    }
}

/// Complete order book for a market
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OrderBook {
    pub bids: OrderBookSide,
    pub asks: OrderBookSide,
    /// Timestamp of the last update
    pub last_update: Option<DateTime<Utc>>,
}

impl OrderBook {
    pub fn new() -> Self {
        Self {
            bids: OrderBookSide::new(),
            asks: OrderBookSide::new(),
            last_update: None,
        }
    }

    /// Get the best bid price
    pub fn best_bid(&self) -> Option<i64> {
        self.bids.best_bid().map(|(p, _)| p)
    }

    /// Get the best ask price
    pub fn best_ask(&self) -> Option<i64> {
        self.asks.best_ask().map(|(p, _)| p)
    }

    /// Check if the order book has valid data
    pub fn is_valid(&self) -> bool {
        self.bids.best_bid().is_some() || self.asks.best_ask().is_some()
    }
}

/// Normalized market update event pushed to Kafka
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketUpdate {
    /// Canonical market identifier (partition key)
    pub market_id: CanonicalMarketId,
    /// Source exchange
    pub exchange: Exchange,
    /// Exchange-specific market/asset identifier
    pub exchange_market_id: String,
    /// Type of update
    pub update_type: UpdateType,
    /// Bid updates (price, quantity)
    pub bid_updates: Vec<PriceLevel>,
    /// Ask updates (price, quantity)
    pub ask_updates: Vec<PriceLevel>,
    /// Event timestamp from the exchange
    pub event_timestamp: DateTime<Utc>,
    /// System arrival timestamp (when we received it)
    pub system_timestamp: DateTime<Utc>,
    /// Sequence number for ordering (exchange-provided if available)
    pub sequence: Option<u64>,
}

/// Type of order book update
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateType {
    /// Full order book snapshot
    Snapshot,
    /// Incremental delta update
    Delta,
}

/// Detected arbitrage opportunity
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbitrageOpportunity {
    /// Canonical market identifier
    pub market_id: CanonicalMarketId,
    /// Timestamp when arbitrage was detected
    pub detected_at: DateTime<Utc>,
    /// Exchange A (the one with higher bid)
    pub buy_exchange: Exchange,
    /// Buy price (best ask on buy exchange)
    pub buy_price: i64,
    /// Exchange B (the one with lower ask)
    pub sell_exchange: Exchange,
    /// Sell price (best bid on sell exchange)
    pub sell_price: i64,
    /// Spread in cents (sell_price - buy_price)
    pub spread_cents: i64,
}

impl ArbitrageOpportunity {
    /// Check if this is a profitable arbitrage (spread > 1 cent)
    pub fn is_profitable(&self) -> bool {
        self.spread_cents > 1
    }
}

/// Market state holder for both exchanges
#[derive(Debug, Clone, Default)]
pub struct MarketPair {
    pub kalshi: OrderBook,
    pub polymarket: OrderBook,
}

impl MarketPair {
    pub fn new() -> Self {
        Self {
            kalshi: OrderBook::new(),
            polymarket: OrderBook::new(),
        }
    }

    /// Update the order book for a specific exchange
    pub fn update(&mut self, exchange: Exchange, update: &MarketUpdate) {
        let book = match exchange {
            Exchange::Kalshi => &mut self.kalshi,
            Exchange::Polymarket => &mut self.polymarket,
        };

        match update.update_type {
            UpdateType::Snapshot => {
                book.bids.apply_snapshot(update.bid_updates.clone());
                book.asks.apply_snapshot(update.ask_updates.clone());
            }
            UpdateType::Delta => {
                for level in &update.bid_updates {
                    book.bids.update(level.price, level.quantity);
                }
                for level in &update.ask_updates {
                    book.asks.update(level.price, level.quantity);
                }
            }
        }
        book.last_update = Some(update.event_timestamp);
    }

    /// Check for arbitrage opportunities between the two books
    /// Returns Some(ArbitrageOpportunity) if profitable arbitrage exists
    pub fn check_arbitrage(&self, market_id: &CanonicalMarketId) -> Option<ArbitrageOpportunity> {
        let kalshi_bid = self.kalshi.best_bid();
        let kalshi_ask = self.kalshi.best_ask();
        let poly_bid = self.polymarket.best_bid();
        let poly_ask = self.polymarket.best_ask();

        // Case 1: Kalshi bid > Polymarket ask (buy on Poly, sell on Kalshi)
        if let (Some(k_bid), Some(p_ask)) = (kalshi_bid, poly_ask) {
            if k_bid > p_ask {
                let spread = k_bid - p_ask;
                if spread > 1 {
                    return Some(ArbitrageOpportunity {
                        market_id: market_id.clone(),
                        detected_at: Utc::now(),
                        buy_exchange: Exchange::Polymarket,
                        buy_price: p_ask,
                        sell_exchange: Exchange::Kalshi,
                        sell_price: k_bid,
                        spread_cents: spread,
                    });
                }
            }
        }

        // Case 2: Polymarket bid > Kalshi ask (buy on Kalshi, sell on Poly)
        if let (Some(p_bid), Some(k_ask)) = (poly_bid, kalshi_ask) {
            if p_bid > k_ask {
                let spread = p_bid - k_ask;
                if spread > 1 {
                    return Some(ArbitrageOpportunity {
                        market_id: market_id.clone(),
                        detected_at: Utc::now(),
                        buy_exchange: Exchange::Kalshi,
                        buy_price: k_ask,
                        sell_exchange: Exchange::Polymarket,
                        sell_price: p_bid,
                        spread_cents: spread,
                    });
                }
            }
        }

        None
    }

    /// Check if both books have recent data within the specified window
    pub fn has_recent_data(&self, window_ms: i64) -> bool {
        let now = Utc::now();
        
        let kalshi_recent = self.kalshi.last_update
            .map(|t| (now - t).num_milliseconds() <= window_ms)
            .unwrap_or(false);
        
        let poly_recent = self.polymarket.last_update
            .map(|t| (now - t).num_milliseconds() <= window_ms)
            .unwrap_or(false);
        
        kalshi_recent && poly_recent
    }
}

/// CSV log record for analysis
#[derive(Debug, Serialize)]
pub struct AnalysisLogRecord {
    pub exchange: String,
    pub market_id: String,
    pub event_ts: String,
    pub system_arrival_ts: String,
    pub latency_ms: i64,
    pub arb_found_bool: bool,
}

impl AnalysisLogRecord {
    pub fn new(
        exchange: Exchange,
        market_id: &str,
        event_ts: DateTime<Utc>,
        system_ts: DateTime<Utc>,
        arb_found: bool,
    ) -> Self {
        let latency_ms = (system_ts - event_ts).num_milliseconds();
        Self {
            exchange: exchange.to_string(),
            market_id: market_id.to_string(),
            event_ts: event_ts.to_rfc3339(),
            system_arrival_ts: system_ts.to_rfc3339(),
            latency_ms,
            arb_found_bool: arb_found,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_order_book_side_best_bid() {
        let mut side = OrderBookSide::new();
        side.update(50, 10.0);
        side.update(55, 5.0);
        side.update(45, 15.0);
        
        assert_eq!(side.best_bid(), Some((55, 5.0)));
    }

    #[test]
    fn test_order_book_side_best_ask() {
        let mut side = OrderBookSide::new();
        side.update(50, 10.0);
        side.update(55, 5.0);
        side.update(45, 15.0);
        
        assert_eq!(side.best_ask(), Some((45, 15.0)));
    }

    #[test]
    fn test_arbitrage_detection() {
        let mut pair = MarketPair::new();
        
        // Kalshi: bid 56, ask 58
        pair.kalshi.bids.update(56, 100.0);
        pair.kalshi.asks.update(58, 100.0);
        pair.kalshi.last_update = Some(Utc::now());
        
        // Polymarket: bid 52, ask 53
        pair.polymarket.bids.update(52, 100.0);
        pair.polymarket.asks.update(53, 100.0);
        pair.polymarket.last_update = Some(Utc::now());
        
        // Kalshi bid (56) > Polymarket ask (53) => arbitrage with spread of 3!
        let arb = pair.check_arbitrage(&"TEST-MARKET".to_string());
        assert!(arb.is_some());
        
        let arb = arb.unwrap();
        assert_eq!(arb.spread_cents, 3);
        // Spread is 3 cents, which IS profitable (needs > 1)
        assert!(arb.is_profitable());
    }
}

