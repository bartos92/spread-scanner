# Crypto Price Spread Scanner

Multi-exchange arbitrage scanner that detects price divergences between USDT perpetual futures across **Bybit, Binance, OKX, MEXC, and Bitget**. Sends real-time Telegram alerts when spreads open, evolve, and close.

![Python](https://img.shields.io/badge/python-3.10+-blue.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)
![Status](https://img.shields.io/badge/status-active-brightgreen.svg)

## What it does

Scans ~2000 perpetual contracts across five exchanges every 30 seconds, identifies price divergences ≥0.5% for the same asset, and sends structured alerts to Telegram:

1. **Entry signal** when a spread opens — with recommended long/short sides, both prices, and current funding rates
2. **Update** when the spread widens or narrows by ≥0.2%
3. **Close signal** when the spread converges below 0.1% — indicating positions should be closed

Funding rate is displayed as supplementary information (net effect per cycle), not as the primary trigger.

## Example alert

```
🚨 RAVE  Bybit ↔ Bitget
━━━━━━━━━━━━━━━━━━
🟢 Bybit  long   1.26329
🔴 Bitget short  1.27835

📊 Price spread: 1.1921%
🟢 Potential profit: +1.1159%

💰 Funding rates (reference):
   Bybit:  +0.0995% / 8h   ⏱ 00:26:49
   Bitget: +0.0233% / 1h   ⏱ 00:26:49
✅ Net funding per cycle: -0.0762%
```

## Architecture highlights

### Concurrent multi-exchange fetching
All five exchanges are queried in parallel via `ThreadPoolExecutor`. OKX and MEXC require per-symbol funding rate calls, so those are additionally parallelized internally (configurable concurrency).

### Delisted contract filtering
Exchanges continue serving frozen prices for delisted or settling contracts through their public APIs. Without filtering, this produces phantom "arbitrage" signals of 50–150%. The scanner enforces active-contract whitelists at the source:

- **Binance:** `exchangeInfo` filtered by `status == TRADING` and `contractType == PERPETUAL`
- **MEXC:** `contract/detail` filtered by `state == 0` (enabled)
- **Bitget:** implicit filtering — symbols without a valid funding rate are dropped
- **Bybit:** stale funding data caught via `nextFundingTime` sanity checks

### Stateful signal lifecycle
Each active signal is tracked by `(symbol, exchange_pair)`. State stores the original long/short assignment, the last-sent spread value, and the peak spread. This enables:
- **Delta-based re-alerting** (only when spread changes ≥0.2%, avoiding spam)
- **Correct close notifications** with the original direction preserved even if prices flip
- **Silent cleanup** when a symbol disappears from either exchange (no fake close alerts)

### Fault tolerance
- If any single exchange fails, the scanner continues with the remaining four
- Active signals are preserved across transient API failures (not falsely closed)
- All errors are logged with context; the loop never crashes on network issues

### Bybit funding interval bug fix
Bybit's REST `/v5/market/tickers` endpoint uses `fundingIntervalHour` (in hours, as string), not `fundingInterval`. A commonly missed detail that causes every symbol to appear as 8h even when the real interval is 1h or 4h. The scanner reads the correct field.

## Configuration

All tunable parameters are constants at the top of `price_spread_scanner.py`:

| Parameter | Default | Purpose |
|---|---|---|
| `PRICE_SPREAD_THRESHOLD` | `0.5%` | Minimum spread to trigger entry signal |
| `RESIGNAL_STEP` | `0.2%` | Spread change required to send an update |
| `SPREAD_CLOSE_THRESHOLD` | `0.1%` | Spread level considered "closed" |
| `MIN_POTENTIAL_PROFIT` | `0.4%` | Skip signals where funding erodes the price spread below this |
| `SCAN_INTERVAL` | `30s` | Time between full scans |
| `HEARTBEAT_INTERVAL` | `300s` | Interval for status heartbeat messages |
| `OKX_FUNDING_CONCURRENCY` | `10` | Parallel funding requests to OKX |
| `MEXC_FUNDING_CONCURRENCY` | `10` | Parallel funding requests to MEXC |

## Setup

```bash
git clone https://github.com/<your-username>/price-spread-scanner.git
cd price-spread-scanner
python -m venv venv
source venv/bin/activate       # Linux/Mac
# venv\Scripts\activate        # Windows
pip install -r requirements.txt
```

Create your config:

```bash
cp config.example.json config.json
```

Edit `config.json`:

```json
{
  "telegram_bot_token": "1234567890:AAAA...",
  "telegram_chat_id": "123456789"
}
```

Get a bot token from [@BotFather](https://t.me/BotFather) and your chat ID from [@userinfobot](https://t.me/userinfobot).

## Run

```bash
python price_spread_scanner.py
```

The scanner will:
- Send a startup message to Telegram
- Log all signals to `price_signals.csv`
- Send heartbeats every 5 minutes with per-exchange status

## Output files

- `price_signals.csv` — full history of sent signals with prices, funding rates, and computed profit
- Console — structured logs with `[SIG]`, `[UPD]`, `[CLS]`, and `[DROP]` tags for each state transition

## Tech stack

- **Python 3.10+** — modern type hints, structural pattern matching where useful
- **`requests`** — HTTP client (only external dependency)
- **`concurrent.futures`** — parallel exchange fetching
- **Telegram Bot API** — alerting

Zero framework dependencies. Runs anywhere Python runs — laptop, VPS, Docker.

## Disclaimer

This is a signal detection tool. Real-world arbitrage requires accounting for exchange fees, funding costs during hold time, slippage on entry/exit, transfer times between exchanges, and execution latency. The scanner surfaces opportunities; profitability depends on execution.

## License

MIT — see [LICENSE](LICENSE).
