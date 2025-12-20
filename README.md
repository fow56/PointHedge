# Crypto Listing Trading Bot

An advanced HFT (High-Frequency Trading) bot that monitors Upbit exchange for new coin listings and automatically executes protected trades on Bybit with comprehensive risk management.

## Architecture

This system uses a modular, asynchronous architecture built with Python and asyncio:

### Core Modules

1. **SignalManager (UpbitScanner)**
   - Monitors Upbit exchange via HTTP polling for new KRW trading pairs
   - Detects new listings in real-time with configurable polling intervals
   - Filters out blacklisted coins automatically

2. **MarketDataEngine**
   - Runs continuously in parallel to maintain price cache for all tracked symbols
   - Stores rolling window of price history (configurable, default 5 minutes)
   - Pre-computes volatility metrics to enable instant decision-making
   - **Critical**: No API calls needed during signal evaluation - uses local cache

3. **ExecutionEngine (BybitGuard)**
   - Pre-trade risk filters protect capital:
     - **Volatility Check**: Rejects if price pumped >X% in last minute
     - **Volume Check**: Ensures sufficient liquidity exists
     - **Price Range**: Validates coin price is within acceptable range
   - Supports Bybit Unified Trading Account (UTA)
   - Prefers Futures (Long with leverage), falls back to Spot if unavailable
   - Risk-based position sizing using percentage of capital

4. **RiskManager**
   - **MOST IMPORTANT MODULE** - Never abandons a position
   - **Smart Trailing Stop**: Activates after profit target, trails price with configurable callback
   - **Panic Sell**: Immediate market exit if price drops below threshold
   - **Time-based Exit**: Closes position if price stagnates (prevents capital lock)
   - Monitors all positions in real-time with 1-second precision

5. **Logging & Configuration**
   - All parameters in `config.yaml` for easy adjustment
   - Comprehensive logging of every decision (why entered, why skipped)
   - Separate trade log for P&L analysis

## Setup

### 1. Configure API Keys

Copy the example config and add your Bybit API credentials:

```bash
cp config.example.yaml config.yaml
```

Edit `config.yaml` and replace:
- `api_key`: Your Bybit API key
- `api_secret`: Your Bybit API secret
- `testnet`: Set to `false` for production trading

### 2. Configure Risk Parameters

Review and adjust these critical settings in `config.yaml`:

- `max_pump_threshold`: Skip if coin already pumped X% (prevents chasing)
- `position_risk_percent`: How much capital to risk per trade (default 2%)
- `panic_sell_threshold`: Emergency exit level (default -5%)
- `trailing_stop.activation_percent`: When to activate trailing stop (default 3% profit)
- `trailing_stop.callback_rate`: How much pullback to allow before exit (default 2%)

### 3. Run the Bot

```bash
python main.py
```

The bot will:
1. Initialize all systems
2. Start monitoring Upbit for new listings
3. Maintain Bybit price cache in real-time
4. Execute trades automatically when valid signals appear
5. Manage all open positions with active risk monitoring

## How It Works

### Signal Flow

```
New Listing on Upbit (KRW-COIN)
    ↓
UpbitScanner detects it
    ↓
Convert to Bybit symbol (COINUSDT)
    ↓
Check Pre-Trade Filters:
  - Already pumped too much? → REJECT
  - Volume too low? → REJECT
  - Price out of range? → REJECT
    ↓
All filters PASS → EXECUTE TRADE
    ↓
RiskManager starts monitoring:
  - Track highest price
  - Check for panic sell condition
  - Check for stagnation
  - Activate trailing stop when profitable
  - Close position when stop hit
```

### Capital Protection Logic

Every position is protected by THREE independent safety mechanisms:

1. **Panic Sell**: Hard stop-loss at -5% (configurable)
   - Instant market exit if breach occurs
   - Prevents catastrophic losses

2. **Time-based Exit**: Closes stagnant positions
   - If price hasn't moved significantly in 5 minutes
   - Frees capital for better opportunities

3. **Trailing Stop**: Locks in profits
   - Activates after +3% profit (configurable)
   - Trails price allowing upside
   - Closes if price drops 2% from peak (configurable)

## Project Structure

```
.
├── main.py                    # Entry point and orchestrator
├── config.yaml                # Configuration (API keys, risk params)
├── config.example.yaml        # Template configuration
├── modules/
│   ├── signal_manager.py      # UpbitScanner - detects new listings
│   ├── market_data.py         # MarketDataEngine - price cache
│   ├── execution.py           # BybitGuard - executes trades
│   └── risk_manager.py        # RiskManager - position monitoring
├── utils/
│   ├── logger.py              # Logging system
│   └── helpers.py             # Position sizing, volatility calculations
└── logs/
    ├── trading_bot.log        # Main application log
    └── trades.log             # Trade decisions and P&L
```

## Requirements

- Python 3.11+
- aiohttp (async HTTP client)
- pybit (Bybit API wrapper)
- pyyaml (configuration)
- numpy (statistical calculations)
- python-dateutil (time handling)

## Safety Notes

⚠️ **IMPORTANT**:
- Start with testnet mode (`testnet: true`) to verify strategy
- Use small position sizes initially (`position_risk_percent: 1-2%`)
- Monitor the bot closely during first few trades
- Never expose API keys in code or commits
- Review logs regularly to understand bot decisions

## Logging

The bot logs every decision with full context:

- **Trade Decisions**: Why entered, why skipped, filter values
- **Risk Events**: Panic sells, trailing stops, time exits
- **Position Updates**: Entry/exit prices, P&L percentages
- **System Events**: Initialization, errors, shutdowns

Check `logs/trades.log` for complete trade history.

## Future Enhancements

Potential additions (not yet implemented):

- WebSocket support for Upbit (faster signal detection)
- Twitter/RSS news parsing (early listing signals)
- Spot trading fallback when futures unavailable
- Backtesting framework with historical data
- Web dashboard for monitoring positions
- Telegram notifications for trades

## License

This is a professional trading system. Use at your own risk. The authors are not responsible for any trading losses.
