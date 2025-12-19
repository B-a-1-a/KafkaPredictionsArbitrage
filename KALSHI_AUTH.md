# Kalshi Authentication Setup

Kalshi's WebSocket API requires authentication using API keys. Here's how to set it up:

## 1. Generate API Keys

1. Go to https://kalshi.com/account/api (or https://demo-api.kalshi.co for testing)
2. Click "Generate New API Key"
3. Download the **private key file** (`.pem` format)
4. Copy your **API Key ID**

⚠️ **IMPORTANT**: Save the private key file securely - you cannot download it again!

## 2. Configure the Application

### Add to `.env` file:

```bash
# Kalshi API Credentials
KALSHI_API_KEY_ID=your_api_key_id_here
KALSHI_PRIVATE_KEY_PATH=./kalshi_private_key.pem
```

### Place Your Private Key

```bash
# Copy your private key to the project root
cp ~/Downloads/kalshi_private_key.pem /path/to/KafkaPredictionsArbitrage/
```

Or specify a different path in the `.env` file.

## 3. Verify Setup

```bash
# Check that your key file exists
ls -la kalshi_private_key.pem

# Should show something like:
# -rw-------  1 user  staff  1675 Dec 18 15:00 kalshi_private_key.pem
```

## Demo Environment

For testing without real money, use the demo environment:

1. Sign up at https://demo-kalshi.com
2. Generate demo API keys
3. In `.env`, you can keep the default WebSocket URL (it will auto-detect demo keys)

## Security Best Practices

### File Permissions

```bash
# Restrict private key access (recommended)
chmod 600 kalshi_private_key.pem
```

### Don't Commit Keys

The `.gitignore` file already excludes:
- `*.pem` files
- `.env` files

Never commit your private keys to version control!

### Key Rotation

- Rotate API keys regularly (every 90 days recommended)
- Delete old keys after rotation
- Use separate keys for development and production

## Troubleshooting

### "Failed to connect to Kalshi"

**Check 1**: Verify your API key ID
```bash
grep KALSHI_API_KEY_ID .env
```

**Check 2**: Verify private key file exists
```bash
cat $KALSHI_PRIVATE_KEY_PATH
# Should show: -----BEGIN PRIVATE KEY-----
```

**Check 3**: Test key permissions
```bash
ls -la kalshi_private_key.pem
# Should NOT be world-readable (-rw-------)
```

### "Authentication failed"

- Make sure you're using the correct environment (prod vs demo)
- Verify your API key hasn't been revoked
- Check that your key ID matches the private key file

### "Key file not found"

Update the path in `.env`:
```bash
# Absolute path
KALSHI_PRIVATE_KEY_PATH=/Users/yourname/keys/kalshi_private_key.pem

# Or relative to project root
KALSHI_PRIVATE_KEY_PATH=./keys/kalshi_private_key.pem
```

## Example Setup

```bash
# 1. Create keys directory
mkdir -p ~/.kalshi_keys
chmod 700 ~/.kalshi_keys

# 2. Move private key
mv ~/Downloads/kalshi_private_key.pem ~/.kalshi_keys/
chmod 600 ~/.kalshi_keys/kalshi_private_key.pem

# 3. Update .env
cat >> .env << EOF
KALSHI_API_KEY_ID=abc123def456
KALSHI_PRIVATE_KEY_PATH=/Users/yourname/.kalshi_keys/kalshi_private_key.pem
EOF

# 4. Run the application
cargo run --release
```

## Without Authentication (Public Data Only)

If you want to run without Kalshi authentication:

1. Comment out Kalshi from your `.env` markets:
   ```bash
   # Remove Kalshi tickers, only use Polymarket
   MARKETS=BTC-2025||0xpolymarket_id
   ```

2. The system will skip Kalshi ingestion if no markets are configured

## Next Steps

Once configured, the application will:
- ✅ Authenticate automatically on startup
- ✅ Reconnect with authentication after failures
- ✅ Stream real-time orderbook data from Kalshi

See `README.md` for full setup instructions.

