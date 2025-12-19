# Kafka Predictions Arbitrage

A distributed, stateful stream processing system for real-time arbitrage detection between **Kalshi** and **Polymarket** prediction markets.

## Architecture Overview

```
┌─────────────────┐     ┌─────────────────┐
│  Kalshi WS      │     │  Polymarket WS  │
│  Ingester       │     │  Ingester       │
└────────┬────────┘     └────────┬────────┘
         │                       │
         │  MarketUpdate         │  MarketUpdate
         │  (normalized)         │  (normalized)
         ▼                       ▼
    ┌────────────────────────────────┐
    │       Bounded mpsc Channel      │  ◄── Backpressure
    └────────────────┬───────────────┘
                     │
                     ▼
    ┌────────────────────────────────┐
    │     Kafka/Redpanda Producer    │
    │  (key = CanonicalMarketID)     │
    └────────────────┬───────────────┘
                     │
                     ▼
    ┌────────────────────────────────┐
    │     market_events Topic        │
    │     (3-node Redpanda)          │
    └────────────────┬───────────────┘
                     │
                     ▼
    ┌────────────────────────────────┐
    │    Arbitrage Processor         │
    │  ┌──────────────────────────┐  │
    │  │  MarketState (DashMap)   │  │  ◄── Thread-safe state
    │  │  - Watermarking          │  │
    │  │  - Windowed Join (100ms) │  │
    │  │  - Arbitrage Detection   │  │
    │  └──────────────────────────┘  │
    └────────────────┬───────────────┘
                     │
                     ▼
    ┌────────────────────────────────┐
    │     CSV Analysis Logger        │
    │  (arbitrage_analysis.csv)      │
    └────────────────────────────────┘
```

## Features

### Ingestion Layer
- **Kalshi WebSocket Client**: Connects to `wss://api.elections.kalshi.com/trade-api/ws/v2`
  - Handles `orderbook_snapshot` and `orderbook_delta` messages
  - Normalizes to common `MarketUpdate` format

- **Polymarket WebSocket Client**: Connects to `wss://clob.polymarket.com/ws/market`
  - Handles `initial_dump` and book update messages
  - Converts decimal prices to cents for consistency

### Message Bus
- **Redpanda/Kafka Integration**: 3-node cluster for fault tolerance
- **Key-Based Partitioning**: Uses `CanonicalMarketID` as partition key
  - Ensures all updates for the same market land on the same partition
  - Maintains state consistency for stream-stream joins

### Stateful Processor
- **MarketState**: Thread-safe state using `DashMap<CanonicalMarketID, MarketPair>`
- **BTreeMap Price Levels**: Sorted order book for O(1) best bid/ask access
- **Windowed Stream-Stream Join**: 100ms window for correlating cross-exchange updates
- **Arbitrage Detection**: 
  - If `Kalshi.Bid > Polymarket.Ask` → Buy Poly, Sell Kalshi
  - If `Polymarket.Bid > Kalshi.Ask` → Buy Kalshi, Sell Poly
  - Triggers alert if spread > 1 cent

### Big Data Features
- **Watermarking**: 200ms lateness threshold
  - Late arrivals are logged but excluded from live calculations
- **Backpressure**: Bounded `mpsc` channels (10,000 capacity)
  - Prevents memory exhaustion under load spikes

### Simulation & Analysis
- **Latency Injector**: Configurable 0-50ms random delay
- **CSV Logger**: Records `[Exchange, MarketID, Event_TS, System_Arrival_TS, Latency_MS, Arb_Found_Bool]`

## Prerequisites

- Rust 1.70+ (with `cargo`)
- Docker & Docker Compose
- librdkafka (or use `cmake-build` feature)

### Installing librdkafka

**macOS:**
```bash
brew install librdkafka
```

**Ubuntu/Debian:**
```bash
sudo apt-get install librdkafka-dev
```

**Or use cmake-build feature** (requires cmake):
```toml
# In Cargo.toml
rdkafka = { version = "0.36", features = ["cmake-build"] }
```

## Getting Started

### 1. Configure Kalshi Authentication (Required)

⚠️ **IMPORTANT**: Kalshi's WebSocket API requires authentication. You must set this up before using Kalshi markets.

**Get your API keys:**
1. Visit https://kalshi.com/account/api
2. Generate a new API key pair
3. Download the private key file (`.pem`)
4. Copy your API Key ID

**Configure authentication:**
```bash
# Add to .env
KALSHI_API_KEY_ID=your_api_key_id_here
KALSHI_PRIVATE_KEY_PATH=./kalshi_private_key.pem

# Place your private key file
cp ~/Downloads/kalshi_private_key.pem ./
chmod 600 kalshi_private_key.pem
```

📖 See **[KALSHI_AUTH.md](KALSHI_AUTH.md)** for complete authentication setup guide.

**Without Kalshi keys?** Leave Kalshi tickers empty in `MARKETS` to use Polymarket only.

### 2. Configure Markets

Copy the example environment file and edit it with your actual market tickers:

```bash
cp .env.example .env
```

Edit `.env` and update the `MARKETS` variable with real tickers:

```bash
# Format: CANONICAL_ID|KALSHI_TICKER|POLYMARKET_ASSET_ID
MARKETS=\
BTC-100K|HIGHBITCOIN-100K-24|0xabc123...,\
TRUMP-WINS|INXD-24DEC31-B100000|0xdef456...
```

**Finding Market IDs:**
- **Kalshi tickers**: Visit https://trading-api.kalshi.com/trade-api/v2/markets or browse https://kalshi.com
- **Polymarket asset IDs**: Visit https://clob.polymarket.com/markets or use the Polymarket API

### 3. Start Redpanda Cluster

```bash
docker-compose up -d
```

This starts:
- 3 Redpanda brokers (ports 19092, 29092, 39092)
- Redpanda Console UI (http://localhost:8080)

### 4. Create the Topic

```bash
docker exec -it redpanda-0 rpk topic create market_events \
  --partitions 6 \
  --replicas 3
```

### 5. Build and Run

```bash
cargo build --release
cargo run --release
```

### 6. View Analysis Results

```bash
cat arbitrage_analysis.csv
```

## Configuration

All configuration is done via the `.env` file:

```bash
# Kafka Configuration
KAFKA_BROKERS=localhost:19092,localhost:29092,localhost:39092
MARKET_EVENTS_TOPIC=market_events
CONSUMER_GROUP=arbitrage-processor

# Feature Flags
INJECT_LATENCY=true          # Enable latency simulation
MAX_LATENCY_MS=50            # 0-50ms random delay
ENABLE_LOGGING=true          # Enable CSV logging
LOG_PATH=arbitrage_analysis.csv

# Stream Processing
LATENESS_THRESHOLD_MS=200    # Watermark threshold
JOIN_WINDOW_MS=100           # Stream-stream join window

# Market Mappings (most important!)
MARKETS=\
BTC-100K|HIGHBITCOIN-100K-24|0xabc123...,\
TRUMP-WINS|INXD-24DEC31-B100000|0xdef456...
```

**Market Mapping Format:**
- `CANONICAL_ID`: Your internal name for the market
- `KALSHI_TICKER`: Kalshi market ticker (leave empty if not available)
- `POLYMARKET_ASSET_ID`: Polymarket condition/token ID (leave empty if not available)

## Project Structure

```
src/
├── main.rs              # Application entry point
├── lib.rs               # Library exports
├── models.rs            # Data structures (OrderBook, MarketUpdate, etc.)
├── traits.rs            # MarketIngester trait definition
├── ingesters/
│   ├── mod.rs
│   ├── kalshi.rs        # Kalshi WebSocket client
│   ├── polymarket.rs    # Polymarket WebSocket client
│   └── kafka_producer.rs # Kafka producer wrapper
└── processor/
    ├── mod.rs
    ├── state.rs         # MarketState with DashMap
    ├── consumer.rs      # Kafka consumer & arbitrage logic
    └── logger.rs        # CSV analysis logger
```

## Testing

```bash
cargo test
```

## Monitoring

Access Redpanda Console at http://localhost:8080 to:
- View topic partitions and messages
- Monitor consumer lag
- Check cluster health

## License

MIT

