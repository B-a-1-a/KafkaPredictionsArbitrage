# Quick Setup Guide

## 1. Configure Your Markets

The `.env` file has been created for you. Edit it to add your actual market tickers:

```bash
# Open in your editor
code .env
# or
vim .env
```

### Market Configuration Format

```bash
MARKETS=CANONICAL_ID|KALSHI_TICKER|POLYMARKET_ASSET_ID,ANOTHER_MARKET|KALSHI2|POLY2
```

**Example with Real Markets:**

```bash
MARKETS=\
BTC-100K|HIGHBITCOIN-100K-24|0xabc123def456...,\
TRUMP-WINS|PRES-2024-TRUMP|0xdef456abc789...,\
ETH-5K|ETHEREUM-5K-25|0x789abc456def...
```

### Finding Market IDs

#### Kalshi Tickers

**API Method:**
```bash
curl https://trading-api.kalshi.com/trade-api/v2/markets | jq '.markets[] | {ticker, title}'
```

**Web Method:**
1. Browse https://kalshi.com
2. Click on a market you're interested in
3. Look at the URL or market details for the ticker (e.g., `HIGHBITCOIN-100K-24`)

#### Polymarket Asset IDs

**API Method:**
```bash
curl https://clob.polymarket.com/markets | jq '.[] | {question, condition_id, tokens[0].token_id}'
```

**Web Method:**
1. Browse https://polymarket.com
2. Open browser DevTools (F12)
3. Go to Network tab
4. Click on a market
5. Look for API calls to find the `condition_id` or `token_id`

### Important Notes

- **Leave empty if not listed:** If a market only exists on one exchange, leave the other empty:
  ```bash
  BTC-ONLY-KALSHI|BTCUSD-24DEC31|
  ```

- **Canonical IDs:** These are YOUR internal names. Make them descriptive:
  ```bash
  TRUMP-WIN-2024|...
  BTC-BREAKS-100K|...
  FED-RATE-DECISION|...
  ```

## 2. Other Configuration Options

### Latency Simulation

```bash
# Enable artificial network delays (for testing)
INJECT_LATENCY=true
MAX_LATENCY_MS=50  # Random delay 0-50ms
```

### Stream Processing Windows

```bash
# How old can a message be before it's considered "late"?
LATENESS_THRESHOLD_MS=200

# How recent must data from both exchanges be to check for arbitrage?
JOIN_WINDOW_MS=100
```

### Kafka Configuration

```bash
# If running Redpanda/Kafka elsewhere, update these:
KAFKA_BROKERS=localhost:19092,localhost:29092,localhost:39092
MARKET_EVENTS_TOPIC=market_events
CONSUMER_GROUP=arbitrage-processor
```

## 3. Run the System

```bash
# Make sure Redpanda is running
docker-compose up -d

# Create the topic (first time only)
docker exec redpanda-0 rpk topic create market_events --partitions 6 --replicas 3

# Start the application
cargo run --release
```

## 4. Verify It's Working

Watch the logs for market mappings:

```bash
cargo run --release 2>&1 | grep "Loaded market mapping"
```

You should see output like:

```
INFO ThreadId(01) Loaded market mapping canonical_id=BTC-100K kalshi=Some("HIGHBITCOIN-100K-24") polymarket=Some("0xabc...")
INFO ThreadId(01) Loaded market mapping canonical_id=TRUMP-WINS kalshi=Some("PRES-2024-TRUMP") polymarket=Some("0xdef...")
```

## Troubleshooting

### Error: "MARKETS environment variable not set"

Make sure `.env` file exists in the project root:

```bash
ls -la .env
```

If not, copy from example:

```bash
cp .env.example .env
```

### Warning: "Using example market mappings"

Your `MARKETS` variable is empty or invalid. Check the format:
- Must be: `CANONICAL|KALSHI|POLYMARKET`
- Separate multiple markets with commas
- No spaces around the pipes (`|`)

### WebSocket Connection Errors

This is normal for the example tickers (they don't actually exist). Once you add real tickers, the connections should work.

### No Arbitrage Detected

- Make sure both exchanges have valid data for the same canonical market
- Check that the market is actively trading on both platforms
- The spread must be > 1 cent to trigger an alert
- Data from both exchanges must be within the `JOIN_WINDOW_MS` (default 100ms)

## Example Real-World Setup

```bash
# .env file for 2024 US Election markets
KAFKA_BROKERS=localhost:19092,localhost:29092,localhost:39092
INJECT_LATENCY=false
ENABLE_LOGGING=true
LOG_PATH=election_arbitrage.csv
LATENESS_THRESHOLD_MS=200
JOIN_WINDOW_MS=100

# Real markets (check these are current!)
MARKETS=\
TRUMP-WIN|PRES-2024-TRUMP|0x...,\
BIDEN-WIN|PRES-2024-BIDEN|0x...,\
DEM-WIN|PRES-2024-DEM|0x...
```

Save this, start the system, and it will monitor these markets for arbitrage opportunities in real-time!

