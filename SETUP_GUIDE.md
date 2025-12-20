# Quick Setup Guide

## Step 1: Get Bybit API Keys

1. Go to [Bybit Testnet](https://testnet.bybit.com) or [Bybit Production](https://www.bybit.com)
2. Create an account and log in
3. Go to API Management
4. Create a new API key with these permissions:
   - **Contract Trading** (for futures)
   - **Spot Trading** (for spot fallback)
   - **Wallet** (to read balance)
5. Save your API Key and API Secret securely

## Step 2: Configure the Bot

Edit `config.yaml` and update these fields:

```yaml
bybit:
  api_key: "YOUR_ACTUAL_API_KEY_HERE"
  api_secret: "YOUR_ACTUAL_API_SECRET_HERE"
  testnet: true  # Keep true for testing, set false for production
```

## Step 3: Adjust Risk Parameters (Optional)

Review and customize these settings in `config.yaml`:

### Critical Risk Settings
```yaml
risk:
  max_pump_threshold: 15.0          # Skip if already pumped >15% in 1min
  position_risk_percent: 2.0        # Risk 2% of capital per trade
  panic_sell_threshold: -5.0        # Emergency exit at -5% loss
  
  trailing_stop:
    activation_percent: 3.0         # Activate after +3% profit
    callback_rate: 2.0              # Close if drops 2% from peak
```

### Start Conservative
For your first trades, consider:
- `position_risk_percent: 1.0` (risk only 1% per trade)
- `max_positions: 1` (only one position at a time)
- `max_pump_threshold: 10.0` (stricter pump filter)

## Step 4: Run the Bot

```bash
python main.py
```

You should see:
```
🚀 CRYPTO LISTING BOT STARTING
UpbitScanner initialized
Initialized with XXX known KRW markets
MarketDataEngine initialized
🔍 Bot is now scanning for new listings...
```

## Step 5: Monitor the Bot

### Check Logs
- **Main Log**: `logs/trading_bot.log` - All system events
- **Trade Log**: `logs/trades.log` - Decision making and P&L

### What to Watch For

**New Listing Detected:**
```
🚨 NEW LISTING DETECTED: KRW-NEWCOIN
🎯 Processing signal for KRW-NEWCOIN
```

**Trade Rejected (Filters):**
```
DECISION | NEWCOINUSDT | REJECT | Pump too high | {"pump": "25.50%", "max": "15.0%"}
```

**Trade Approved:**
```
DECISION | NEWCOINUSDT | APPROVED | All filters passed
ENTRY | NEWCOINUSDT | LONG | Price: 1.234 | Size: 100.0 | Type: FUTURES
```

**Risk Manager Active:**
```
Monitoring NEWCOINUSDT | Entry: $1.234 | Panic: -5.0% | Trailing: 3.0%
✅ Trailing stop ACTIVATED | Profit: 3.50% | Peak: $1.277
📊 TRAILING STOP hit | Price: $1.251 | Stop: $1.252
EXIT | NEWCOINUSDT | TRAILING_STOP | Entry: 1.234 | Exit: 1.251 | PnL: +1.38%
```

## Step 6: Stopping the Bot

Press `Ctrl+C` to gracefully shutdown:
```
🛑 SHUTTING DOWN BOT
✅ Shutdown complete
```

The bot will NOT automatically close positions on shutdown. They remain monitored by Bybit's native stop-loss (if configured) or you must manually close them.

## Common Issues

### Issue: "API key invalid"
**Solution**: Double-check your API key and secret in config.yaml. Ensure no extra spaces.

### Issue: "IP rate limit or USA IP"
**Solution**: 
- Bybit blocks USA IPs. Use a VPN if needed.
- Rate limit: Reduce `update_interval` in config (default 1s → try 2s)

### Issue: "No price data available"
**Solution**: 
- Ensure Bybit API is accessible
- Check that the coin symbol exists on Bybit
- Wait a few seconds for market data cache to populate

### Issue: Bot not detecting listings
**Solution**:
- Verify Upbit API is accessible: https://api.upbit.com/v1/market/all
- Check `polling_interval` (default 5s is good)
- Ensure no firewall blocking connections

## Production Checklist

Before running with real money:

- [ ] Tested on testnet with multiple simulated trades
- [ ] Verified all risk parameters work as expected
- [ ] Set appropriate position sizes (`position_risk_percent`)
- [ ] Set `testnet: false` in config.yaml
- [ ] Updated API keys to production keys
- [ ] Monitored bot for at least 24 hours on testnet
- [ ] Have emergency stop plan (Ctrl+C or kill process)
- [ ] Understand that crypto trading is risky

## Best Practices

1. **Start Small**: Begin with 1% position risk
2. **Monitor Closely**: Watch first 5-10 trades manually
3. **Review Logs**: Check trade decisions daily
4. **Adjust Gradually**: Change parameters based on performance
5. **Keep Funds Safe**: Only trade with capital you can afford to lose
6. **Backup Config**: Save working config.yaml versions

## Getting Help

If you encounter issues:
1. Check logs in `logs/` directory
2. Verify config.yaml syntax (use YAML validator)
3. Test API keys manually on Bybit website
4. Review the main README.md for architecture details

Good luck and trade safely! 🚀
