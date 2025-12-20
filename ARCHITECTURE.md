# System Architecture

## Overview
This trading bot is designed with capital protection as the highest priority. Every design decision emphasizes reliability, fault tolerance, and risk management.

## Core Principles

### 1. Defense in Depth
Multiple independent safety mechanisms protect every position:
- **Pre-trade Filters**: Prevent bad entries (volatility, volume, price range)
- **Panic Sell**: Hard stop-loss for catastrophic moves
- **Time-based Exit**: Prevents capital lock in stagnant positions
- **Trailing Stop**: Locks in profits while allowing upside

### 2. Never Abandon a Position
The RiskManager continuously monitors all open positions until:
- Position is successfully closed, OR
- Maximum retry attempts reached with critical alert

### 3. Local Data Cache
- MarketDataEngine maintains rolling price history
- **Zero API calls** during signal evaluation
- Instant decision-making with pre-computed metrics

## Module Responsibilities

### SignalManager (UpbitScanner)
**Purpose**: Detect new listings as fast as possible

**How it works**:
1. Polls Upbit `/market/all` endpoint every N seconds
2. Compares current list vs known markets (set difference)
3. Filters out blacklisted coins
4. Emits signal to callback function

**Key Design**: Simple polling is reliable. WebSocket integration is future enhancement.

### MarketDataEngine
**Purpose**: Maintain real-time price cache for instant evaluation

**How it works**:
1. Runs continuously in parallel (asyncio task)
2. Updates price/volume for all tracked symbols every second
3. When new symbol added, fetches 60 minutes of 1m kline history
4. Stores (timestamp, price) tuples in deque with max length

**Key Design**: 
- Separates data collection from decision-making
- Historical data ensures pump filter has accurate baseline
- Deque automatically discards old data (memory efficient)

### ExecutionEngine (BybitGuard)
**Purpose**: Evaluate signals and execute trades safely

**How it works**:
1. Receives signal (e.g., "KRW-NEWCOIN")
2. Converts to Bybit symbol (NEWCOINUSDT)
3. Loads historical price data (60 minutes)
4. **Pre-trade Filter Chain**:
   - Position limit check
   - Volatility check (1min pump %)
   - Volume check (24h liquidity)
   - Price range check
5. If all filters pass, executes market order
6. Calculates position size based on risk %
7. Prefers Futures (with leverage), falls back to Spot

**Key Design**:
- Fail-fast: Rejects bad signals immediately
- Risk-based sizing: Never risk more than X% per trade
- Logs every decision with full context

### RiskManager
**Purpose**: Protect capital after entry - THE MOST CRITICAL MODULE

**How it works**:
1. Spawns async monitoring task for each position
2. Checks price every 1 second
3. Tracks highest price reached
4. Evaluates all exit conditions in priority order:
   - **Panic Sell** (highest priority)
   - **Time-based Exit**
   - **Trailing Stop** (if activated)
5. On exit trigger, attempts to close position
6. Retries up to 5 times if Bybit API fails
7. Logs critical alert if can't close after retries

**Key Design**:
- Independent monitoring per position (concurrent)
- Retry logic with exponential backoff
- Clear escalation path for failures
- Position only removed after successful close confirmation

## Data Flow

```
New Listing Event (Upbit)
    ↓
SignalManager detects difference
    ↓
Callback to TradingBot.on_new_listing_signal()
    ↓
ExecutionEngine.evaluate_and_enter()
    ├─ Load historical data (60 min klines)
    ├─ Check volatility (1min pump)
    ├─ Check volume (24h)
    ├─ Check price range
    └─ Execute trade (if all pass)
    ↓
Position created in active_positions
    ↓
RiskManager.monitor_position()
    ├─ Spawn async monitor task
    ├─ Loop every 1 second:
    │   ├─ Update highest price
    │   ├─ Check panic sell
    │   ├─ Check stagnant time
    │   ├─ Check trailing stop
    │   └─ Close if triggered
    └─ Remove position after successful close
```

## Concurrency Model

### Main Event Loop
```python
asyncio.gather(
    market_data.run(),      # Updates cache continuously
    scanner.run(),          # Polls Upbit for listings
)
```

### Risk Monitoring
Each position gets its own monitoring task:
```python
asyncio.create_task(self._monitor_loop(position))
```

This allows:
- Multiple positions monitored simultaneously
- Independent exit decisions
- No blocking between positions

## Error Handling Strategy

### Network Errors
- Logged and retried
- Never crash the main loop
- Graceful degradation (skip update cycle)

### API Failures
- Bybit order rejected: Log error, don't enter
- Bybit close rejected: Retry up to 5 times, then alert

### Critical Failures
- Bot logs "CRITICAL" message
- Position remains in active_positions for manual review
- Manual intervention required via exchange UI

## Security

### API Keys
- Stored in config.yaml (gitignored)
- Never exposed in logs
- Read-only permissions not required (we need trading)

### Secrets Management
- Config file should be protected (chmod 600)
- Consider using environment variables for production
- Never commit config.yaml to git

## Performance Considerations

### Memory
- Price cache limited to 1000 entries per symbol (deque maxlen)
- Automatic garbage collection of old data
- Typical usage: <100 MB for 50 symbols

### CPU
- Minimal computation (simple comparisons)
- No heavy calculations in hot loops
- Async I/O prevents blocking

### Network
- 1 second update interval configurable
- Bybit rate limits respected
- Exponential backoff on errors

## Future Enhancements

### Phase 2 (Not Implemented)
1. **WebSocket for Upbit**: Faster listing detection
2. **Spot Fallback**: Trade spot when futures unavailable
3. **Multiple Exchanges**: Support Binance, Coinbase
4. **Advanced Filters**: Volume profile, order book depth
5. **Machine Learning**: Predict pump probability

### Production Readiness Checklist
- [ ] Test on testnet with 100+ trades
- [ ] Verify all risk controls trigger correctly
- [ ] Load test with 10+ concurrent positions
- [ ] Monitor for memory leaks (run 7+ days)
- [ ] Set up alerting (email/Telegram on critical errors)
- [ ] Create runbook for common failure scenarios
- [ ] Implement position reconciliation (sync with Bybit)

## Known Limitations

1. **Bybit API Dependency**: If Bybit is down, bot can't trade
2. **Upbit Polling Delay**: 5 second poll = 5 second lag (use WebSocket in future)
3. **No Position Recovery**: If bot crashes, positions stay open on Bybit
4. **Single Region**: No geographic redundancy
5. **Manual Intervention**: Critical failures require human action

## Testing Strategy

### Unit Tests (To Be Implemented)
- Position sizing calculations
- Pump detection logic
- Price change calculations
- Symbol formatting

### Integration Tests (To Be Implemented)
- Mock Upbit/Bybit APIs
- Test full signal → entry → exit flow
- Test all risk control triggers
- Test retry logic

### Manual Testing Required
1. Run on testnet with small amounts
2. Trigger panic sell manually (market sell to drop price)
3. Trigger time exit (enter stagnant position)
4. Trigger trailing stop (manual price manipulation)
5. Verify logs capture all decisions

## Monitoring in Production

### Key Metrics
- Listings detected per day
- Trades executed / rejected (and why)
- Average time from signal to entry
- Win rate and average P&L
- API error rates
- Close retry attempts

### Log Analysis
```bash
# See all trade decisions
grep "DECISION" logs/trades.log

# See all entries
grep "ENTRY" logs/trades.log

# See all exits with P&L
grep "EXIT" logs/trades.log

# Find critical alerts
grep "CRITICAL" logs/trading_bot.log
```

### Health Checks
- Is MarketDataEngine updating cache?
- Is UpbitScanner detecting markets?
- Are positions being monitored?
- Are API keys valid?

Good luck and trade safely!
