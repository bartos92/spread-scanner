"""
Price Spread Scanner: Bybit + Binance + OKX + MEXC + Bitget
------------------------------------------------------------
Scans all USDT perpetual contracts. For every pair of exchanges where
|price_spread| >= THRESHOLD, sends a signal to Telegram.

Long is opened on the exchange with the cheaper price, short on the more
expensive one. Funding rate is displayed as supplementary information
(can add to or eat into profit depending on the signs of long/short rates).

Re-signal is sent when |price_spread| changes by >= RESIGNAL_STEP compared
to the previously sent value. Once the spread drops below SPREAD_CLOSE_THRESHOLD,
a close notification is sent.

Run:  python price_spread_scanner.py
"""

import csv
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from itertools import combinations
from pathlib import Path

import requests

# ---------- SETTINGS ----------

SCRIPT_DIR = Path(__file__).resolve().parent
CONFIG_PATH = SCRIPT_DIR / "config.json"
CSV_PATH = SCRIPT_DIR / "price_signals.csv"

PRICE_SPREAD_THRESHOLD = 0.5      # minimum price spread to trigger a signal, %
RESIGNAL_STEP = 0.2               # spread change needed to send an update, %
SPREAD_CLOSE_THRESHOLD = 0.1      # spread level considered "closed", %
MIN_POTENTIAL_PROFIT = 0.4        # minimum potential profit (price + funding), %
SCAN_INTERVAL = 30                # seconds between scans
HEARTBEAT_INTERVAL = 5 * 60       # heartbeat message interval, seconds
INTERVAL_REFRESH = 60 * 60        # Binance funding interval refresh, seconds

# OKX funding concurrency (one request per symbol)
OKX_FUNDING_CONCURRENCY = 10
# Same for MEXC
MEXC_FUNDING_CONCURRENCY = 10

# Endpoints
BYBIT_TICKERS_URL = "https://api.bybit.com/v5/market/tickers"
BINANCE_PREMIUM_URL = "https://fapi.binance.com/fapi/v1/premiumIndex"
BINANCE_FUNDING_INFO_URL = "https://fapi.binance.com/fapi/v1/fundingInfo"
BINANCE_EXCHANGE_INFO_URL = "https://fapi.binance.com/fapi/v1/exchangeInfo"
OKX_TICKERS_URL = "https://www.okx.com/api/v5/market/tickers"
OKX_FUNDING_URL = "https://www.okx.com/api/v5/public/funding-rate"
MEXC_TICKERS_URL = "https://contract.mexc.com/api/v1/contract/ticker"
MEXC_FUNDING_URL = "https://contract.mexc.com/api/v1/contract/funding_rate/{symbol}"
MEXC_DETAIL_URL = "https://contract.mexc.com/api/v1/contract/detail"
BITGET_TICKERS_URL = "https://api.bitget.com/api/v2/mix/market/tickers"
BITGET_FUNDING_URL = "https://api.bitget.com/api/v2/mix/market/current-fund-rate"

TRADE_URLS = {
    "Bybit": "https://www.bybit.com/trade/usdt/{symbol}",
    "Binance": "https://www.binance.com/en/futures/{symbol}",
    "OKX": "https://www.okx.com/trade-swap/{okx_symbol_lower}",
    "MEXC": "https://futures.mexc.com/exchange/{mexc_symbol}",
    "Bitget": "https://www.bitget.com/futures/usdt/{symbol}",
}

HTTP_TIMEOUT = 10


# ---------- LOG ----------

def log(msg: str):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


# ---------- CONFIG ----------

def load_config() -> dict:
    if not CONFIG_PATH.exists():
        template = {
            "telegram_bot_token": "PASTE_YOUR_BOT_TOKEN_HERE",
            "telegram_chat_id": "PASTE_YOUR_CHAT_ID_HERE"
        }
        CONFIG_PATH.write_text(json.dumps(template, indent=2), encoding="utf-8")
        log(f"[!] Created config template at {CONFIG_PATH}. Fill it in and run again.")
        sys.exit(1)

    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        cfg = json.load(f)

    if "PASTE" in cfg.get("telegram_bot_token", "") or "PASTE" in str(cfg.get("telegram_chat_id", "")):
        log(f"[!] Fill in {CONFIG_PATH} — placeholders still present.")
        sys.exit(1)

    return cfg


# ---------- SYMBOL NORMALIZATION ----------

def okx_to_unified(okx_symbol: str) -> str | None:
    """RAVE-USDT-SWAP -> RAVEUSDT. Returns None if not a USDT perp."""
    parts = okx_symbol.split("-")
    if len(parts) == 3 and parts[1] == "USDT" and parts[2] == "SWAP":
        return f"{parts[0]}USDT"
    return None


def unified_to_okx(symbol: str) -> str:
    """RAVEUSDT -> RAVE-USDT-SWAP."""
    base = symbol[:-4]
    return f"{base}-USDT-SWAP"


def mexc_to_unified(mexc_symbol: str) -> str | None:
    """BTC_USDT -> BTCUSDT. Returns None if not a USDT perp."""
    parts = mexc_symbol.split("_")
    if len(parts) == 2 and parts[1] == "USDT":
        return f"{parts[0]}USDT"
    return None


def unified_to_mexc(symbol: str) -> str:
    """BTCUSDT -> BTC_USDT."""
    base = symbol[:-4]
    return f"{base}_USDT"


# ---------- BYBIT ----------

def fetch_bybit_all() -> dict | None:
    try:
        r = requests.get(
            BYBIT_TICKERS_URL,
            params={"category": "linear"},
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
        if data.get("retCode") != 0:
            log(f"[ERR] Bybit: retCode={data.get('retCode')} msg={data.get('retMsg')}")
            return None

        out: dict[str, dict] = {}
        for item in data.get("result", {}).get("list", []):
            sym = item.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            try:
                price = float(item.get("lastPrice") or 0)
                fr = float(item.get("fundingRate") or 0)
                next_ts = int(item.get("nextFundingTime") or 0)
                # Bybit REST v5 returns fundingIntervalHour (in hours, string),
                # NOT fundingInterval as one might expect.
                # Without this fix, every symbol shows as 480 min = 8h,
                # even when the real interval is 1h or 4h.
                interval_hours_str = item.get("fundingIntervalHour")
                if interval_hours_str:
                    interval_min = int(float(interval_hours_str) * 60)
                else:
                    interval_min = 480
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            out[sym] = {
                "price": price,
                "funding_rate": fr,
                "next_funding_ts": next_ts,
                "interval_min": interval_min,
            }
        return out
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] Bybit: {type(e).__name__}: {e}")
        return None


# ---------- BINANCE ----------

def fetch_binance_trading_symbols() -> set[str] | None:
    """
    Returns a set of symbols currently trading (status == TRADING).
    Filters out delisted / PENDING_TRADING / SETTLING / CLOSE.
    Without this, premiumIndex continues serving a "frozen" price for
    delisted contracts along with a valid nextFundingTime, producing
    phantom signals with 100%+ spread (e.g. SNTUSDT, ORBSUSDT).
    """
    try:
        r = requests.get(BINANCE_EXCHANGE_INFO_URL, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
        symbols = data.get("symbols") or []
        trading = {
            s["symbol"] for s in symbols
            if s.get("status") == "TRADING"
            and s.get("contractType") == "PERPETUAL"
            and s.get("quoteAsset") == "USDT"
        }
        return trading
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] Binance exchangeInfo: {type(e).__name__}: {e}")
        return None


def fetch_binance_all() -> dict | None:
    # Fetch whitelist of actively trading symbols first
    trading_symbols = fetch_binance_trading_symbols()
    if trading_symbols is None:
        # Return None rather than risk phantom signals without the whitelist
        return None

    try:
        r = requests.get(BINANCE_PREMIUM_URL, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
        if not isinstance(data, list):
            log(f"[ERR] Binance premiumIndex: unexpected response")
            return None

        out: dict[str, dict] = {}
        skipped = 0
        for item in data:
            sym = item.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            # Key filter: only actively trading contracts
            if sym not in trading_symbols:
                skipped += 1
                continue
            try:
                price = float(item.get("markPrice") or 0)
                fr = float(item.get("lastFundingRate") or 0)
                next_ts = int(item.get("nextFundingTime") or 0)
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            out[sym] = {
                "price": price,
                "funding_rate": fr,
                "next_funding_ts": next_ts,
                "interval_min": 480,  # overridden below by fundingInfo
            }
        if skipped:
            log(f"[*] Binance: filtered out {skipped} non-TRADING symbols")
        return out
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] Binance: {type(e).__name__}: {e}")
        return None


def fetch_binance_intervals() -> dict:
    intervals: dict[str, int] = {}
    try:
        r = requests.get(BINANCE_FUNDING_INFO_URL, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
        if isinstance(data, list):
            for item in data:
                sym = item.get("symbol", "")
                hours = item.get("fundingIntervalHours")
                if sym and hours:
                    intervals[sym] = int(float(hours) * 60)
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[WRN] Binance fundingInfo: {type(e).__name__}: {e}")
    return intervals


# ---------- OKX ----------

def fetch_okx_tickers() -> dict | None:
    try:
        r = requests.get(
            OKX_TICKERS_URL,
            params={"instType": "SWAP"},
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
        if str(data.get("code")) != "0":
            log(f"[ERR] OKX tickers: code={data.get('code')} msg={data.get('msg')}")
            return None

        out: dict[str, dict] = {}
        for item in data.get("data", []):
            inst_id = item.get("instId", "")
            unified = okx_to_unified(inst_id)
            if not unified:
                continue
            try:
                price = float(item.get("last") or 0)
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            out[unified] = {
                "price": price,
                "okx_symbol": inst_id,
            }
        return out
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] OKX tickers: {type(e).__name__}: {e}")
        return None


def fetch_okx_funding_one(inst_id: str) -> dict | None:
    """
    OKX semantics:
      fundingTime     — NEAREST settlement moment (used for countdown)
      nextFundingTime — settlement AFTER the nearest one (used to derive interval)
      fundingRate     — current rate (will be paid at fundingTime)
    """
    try:
        r = requests.get(
            OKX_FUNDING_URL,
            params={"instId": inst_id},
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
        if str(data.get("code")) != "0":
            return None
        items = data.get("data") or []
        if not items:
            return None
        item = items[0]
        fr = float(item.get("fundingRate") or 0)
        next_ts = int(item.get("fundingTime") or 0)
        try:
            after_next_ts = int(item.get("nextFundingTime") or 0)
            if next_ts and after_next_ts and after_next_ts > next_ts:
                interval_min = (after_next_ts - next_ts) // 60000
            else:
                interval_min = 480
        except (ValueError, TypeError):
            interval_min = 480
        return {
            "funding_rate": fr,
            "next_funding_ts": next_ts,
            "interval_min": interval_min,
        }
    except (requests.RequestException, ValueError, KeyError):
        return None


def fetch_okx_all() -> dict | None:
    tickers = fetch_okx_tickers()
    if tickers is None:
        return None

    result: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=OKX_FUNDING_CONCURRENCY) as ex:
        fut_to_sym = {
            ex.submit(fetch_okx_funding_one, t["okx_symbol"]): sym
            for sym, t in tickers.items()
        }
        for fut in as_completed(fut_to_sym):
            sym = fut_to_sym[fut]
            funding = fut.result()
            if funding is None:
                continue
            tick = tickers[sym]
            result[sym] = {
                "price": tick["price"],
                "okx_symbol": tick["okx_symbol"],
                **funding,
            }
    return result


# ---------- MEXC ----------

def fetch_mexc_active_symbols() -> set[str] | None:
    """
    Returns set of MEXC symbols (format BTC_USDT) currently trading.
    MEXC contract/detail exposes a 'state' field:
      0 = enabled (normal trading)
      1 = delivery / settling
      2 = completed / delisted
      3 = new (pre-launch)
      4 = no_trading (suspended)
    Without this filter, the ticker endpoint keeps serving frozen prices
    for delisted/suspended contracts, producing phantom signals.
    """
    try:
        r = requests.get(MEXC_DETAIL_URL, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
        if not data.get("success"):
            log(f"[ERR] MEXC detail: success=false code={data.get('code')}")
            return None
        active = set()
        for item in data.get("data") or []:
            sym = item.get("symbol", "")
            state = item.get("state")
            # Only state == 0 (enabled). Anything else is not tradable.
            if sym and state == 0:
                active.add(sym)
        return active
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] MEXC detail: {type(e).__name__}: {e}")
        return None


def fetch_mexc_tickers() -> dict | None:
    try:
        r = requests.get(MEXC_TICKERS_URL, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
        if not data.get("success"):
            log(f"[ERR] MEXC tickers: success=false code={data.get('code')}")
            return None

        items = data.get("data") or []
        out: dict[str, dict] = {}
        for item in items:
            mexc_sym = item.get("symbol", "")
            unified = mexc_to_unified(mexc_sym)
            if not unified:
                continue
            try:
                price = float(item.get("lastPrice") or 0)
                fr = float(item.get("fundingRate") or 0)
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            out[unified] = {
                "price": price,
                "funding_rate": fr,
                "mexc_symbol": mexc_sym,
            }
        return out
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] MEXC tickers: {type(e).__name__}: {e}")
        return None


def fetch_mexc_funding_one(mexc_symbol: str) -> dict | None:
    try:
        r = requests.get(
            MEXC_FUNDING_URL.format(symbol=mexc_symbol),
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
        if not data.get("success"):
            return None
        d = data.get("data") or {}
        next_ts = int(d.get("nextSettleTime") or 0)
        cycle_h = d.get("collectCycle")
        if cycle_h:
            interval_min = int(float(cycle_h) * 60)
        else:
            interval_min = 480
        return {
            "next_funding_ts": next_ts,
            "interval_min": interval_min,
        }
    except (requests.RequestException, ValueError, KeyError):
        return None


def fetch_mexc_all() -> dict | None:
    # Whitelist of active contracts first (state == 0)
    active_symbols = fetch_mexc_active_symbols()
    if active_symbols is None:
        # Same reasoning as Binance — return None rather than risk phantoms
        return None

    tickers = fetch_mexc_tickers()
    if tickers is None:
        return None

    # Filter tickers: keep only actively trading contracts
    skipped = 0
    filtered_tickers = {}
    for sym, t in tickers.items():
        if t["mexc_symbol"] not in active_symbols:
            skipped += 1
            continue
        filtered_tickers[sym] = t
    if skipped:
        log(f"[*] MEXC: filtered out {skipped} non-active symbols")
    tickers = filtered_tickers

    result: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=MEXC_FUNDING_CONCURRENCY) as ex:
        fut_to_sym = {
            ex.submit(fetch_mexc_funding_one, t["mexc_symbol"]): sym
            for sym, t in tickers.items()
        }
        for fut in as_completed(fut_to_sym):
            sym = fut_to_sym[fut]
            funding = fut.result()
            tick = tickers[sym]
            if funding is None:
                result[sym] = {
                    "price": tick["price"],
                    "funding_rate": tick["funding_rate"],
                    "mexc_symbol": tick["mexc_symbol"],
                    "next_funding_ts": 0,
                    "interval_min": 480,
                }
            else:
                result[sym] = {
                    "price": tick["price"],
                    "funding_rate": tick["funding_rate"],
                    "mexc_symbol": tick["mexc_symbol"],
                    **funding,
                }
    return result


# ---------- BITGET ----------

def fetch_bitget_all() -> dict | None:
    # 1) Tickers
    try:
        r = requests.get(
            BITGET_TICKERS_URL,
            params={"productType": "usdt-futures"},
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
        if str(data.get("code")) != "00000":
            log(f"[ERR] Bitget tickers: code={data.get('code')} msg={data.get('msg')}")
            return None

        prices: dict[str, float] = {}
        for item in data.get("data") or []:
            sym = item.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            try:
                price = float(item.get("lastPr") or 0)
            except (ValueError, TypeError):
                continue
            if price <= 0:
                continue
            prices[sym] = price
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] Bitget tickers: {type(e).__name__}: {e}")
        return None

    # 2) Funding (single batch call)
    try:
        r = requests.get(
            BITGET_FUNDING_URL,
            params={"productType": "usdt-futures"},
            timeout=HTTP_TIMEOUT,
        )
        r.raise_for_status()
        data = r.json()
        if str(data.get("code")) != "00000":
            log(f"[ERR] Bitget funding: code={data.get('code')} msg={data.get('msg')}")
            return None

        fundings: dict[str, dict] = {}
        for item in data.get("data") or []:
            sym = item.get("symbol", "")
            if not sym:
                continue
            try:
                fr = float(item.get("fundingRate") or 0)
                next_ts = int(item.get("nextUpdate") or 0)
                interval_h = item.get("fundingRateInterval")
                interval_min = int(float(interval_h) * 60) if interval_h else 480
            except (ValueError, TypeError):
                continue
            fundings[sym] = {
                "funding_rate": fr,
                "next_funding_ts": next_ts,
                "interval_min": interval_min,
            }
    except (requests.RequestException, ValueError, KeyError) as e:
        log(f"[ERR] Bitget funding: {type(e).__name__}: {e}")
        return None

    # 3) Merge
    out: dict[str, dict] = {}
    for sym, price in prices.items():
        f = fundings.get(sym)
        if f is None:
            continue
        out[sym] = {
            "price": price,
            **f,
        }
    return out


# ---------- FETCH ALL EXCHANGES ----------

EXCHANGES = {
    "Bybit": fetch_bybit_all,
    "Binance": fetch_binance_all,
    "OKX": fetch_okx_all,
    "MEXC": fetch_mexc_all,
    "Bitget": fetch_bitget_all,
}


def fetch_all_exchanges() -> dict[str, dict | None]:
    results: dict[str, dict | None] = {}
    with ThreadPoolExecutor(max_workers=len(EXCHANGES)) as ex:
        futs = {ex.submit(fn): name for name, fn in EXCHANGES.items()}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                results[name] = fut.result()
            except Exception as e:
                log(f"[ERR] {name} top-level: {type(e).__name__}: {e}")
                results[name] = None
    return results


# ---------- FORMATTING ----------

def format_interval(interval_min: int) -> str:
    if interval_min % 60 == 0:
        return f"{interval_min // 60}h"
    return f"{interval_min}m"


def format_countdown(next_funding_ts_ms: int) -> str:
    if not next_funding_ts_ms:
        return "--:--:--"
    now_ms = int(time.time() * 1000)
    delta_s = max(0, (next_funding_ts_ms - now_ms) // 1000)
    h = delta_s // 3600
    m = (delta_s % 3600) // 60
    s = delta_s % 60
    return f"{h:02d}:{m:02d}:{s:02d}"


def trade_url(exchange: str, symbol: str, entry: dict) -> str:
    tpl = TRADE_URLS[exchange]
    if exchange == "OKX":
        okx_sym = entry.get("okx_symbol") or unified_to_okx(symbol)
        return tpl.format(okx_symbol_lower=okx_sym.lower())
    if exchange == "MEXC":
        mexc_sym = entry.get("mexc_symbol") or unified_to_mexc(symbol)
        return tpl.format(mexc_symbol=mexc_sym)
    return tpl.format(symbol=symbol)


def format_close_signal(symbol: str,
                        long_ex: str, long_entry: dict,
                        short_ex: str, short_entry: dict,
                        current_spread_pct: float,
                        peak_spread_pct: float) -> str:
    """
    Close notification: prices have converged, time to lock in profit.
    long_ex / short_ex are preserved from the original signal (not recalculated).
    """
    long_url = trade_url(long_ex, symbol, long_entry)
    short_url = trade_url(short_ex, symbol, short_entry)

    long_price = long_entry["price"]
    short_price = short_entry["price"]

    base = symbol.replace("USDT", "")
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    pair_label = f"{long_ex} ↔ {short_ex}"

    return (
        f"✅ <b>{base}</b>  <i>{pair_label} — spread closed</i>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🟢 <a href=\"{long_url}\"><b>{long_ex}</b></a> long   <code>{long_price}</code>\n"
        f"🔴 <a href=\"{short_url}\"><b>{short_ex}</b></a> short  <code>{short_price}</code>\n"
        f"\n"
        f"📊 Current spread: <b>{current_spread_pct:.4f}%</b>\n"
        f"📈 Peak spread:    <b>{peak_spread_pct:.4f}%</b>\n"
        f"\n"
        f"💡 Prices have converged — positions can be closed\n"
        f"\n"
        f"🕒 <code>{ts}</code>"
    )


def format_signal(symbol: str,
                  long_ex: str, long_entry: dict,
                  short_ex: str, short_entry: dict,
                  price_spread_pct: float, funding_spread_pct: float,
                  is_update: bool = False, prev_spread: float | None = None) -> str:
    """
    long_ex  — exchange with the CHEAPER price (we buy here)
    short_ex — exchange with the MORE EXPENSIVE price (we short here)
    price_spread_pct — always positive (this is our price-based profit)
    funding_spread_pct — funding difference (short - long) in %.
                        Sign indicates whether funding earns us money or costs us.
    """
    long_url = trade_url(long_ex, symbol, long_entry)
    short_url = trade_url(short_ex, symbol, short_entry)

    long_price = long_entry["price"]
    short_price = short_entry["price"]
    long_fr = long_entry["funding_rate"] * 100
    short_fr = short_entry["funding_rate"] * 100
    long_interval = format_interval(long_entry.get("interval_min", 480))
    short_interval = format_interval(short_entry.get("interval_min", 480))
    long_countdown = format_countdown(long_entry.get("next_funding_ts", 0))
    short_countdown = format_countdown(short_entry.get("next_funding_ts", 0))

    base = symbol.replace("USDT", "")
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Price-based profit = always price_spread_pct (positive by construction)
    price_gain = price_spread_pct
    # Funding profit/loss per cycle:
    #   long pays long_fr (if +), short receives short_fr (if +).
    #   Net = short_fr - long_fr per funding interval.
    #   funding_spread_pct is already computed as (short_fr - long_fr).
    funding_gain = funding_spread_pct
    potential_profit = price_gain + funding_gain

    profit_emoji = "🟢" if potential_profit > 0 else "🔴"
    funding_emoji = "✅" if funding_gain >= 0 else "⚠️"

    pair_label = f"{long_ex} ↔ {short_ex}"
    if is_update and prev_spread is not None:
        delta = price_spread_pct - prev_spread
        arrow = "📈" if delta > 0 else "📉"
        header = f"{arrow} <b>{base}</b>  <i>{pair_label} (update)</i>"
    else:
        header = f"🚨 <b>{base}</b>  <i>{pair_label}</i>"

    return (
        f"{header}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🟢 <a href=\"{long_url}\"><b>{long_ex}</b></a> long   <code>{long_price}</code>\n"
        f"🔴 <a href=\"{short_url}\"><b>{short_ex}</b></a> short  <code>{short_price}</code>\n"
        f"\n"
        f"📊 <b>Price spread: {price_spread_pct:.4f}%</b>\n"
        f"{profit_emoji} <b>Potential profit: {potential_profit:+.4f}%</b>\n"
        f"\n"
        f"💰 <b>Funding rates (reference):</b>\n"
        f"   {long_ex}:  <code>{long_fr:+.4f}%</code> / {long_interval}   ⏱ <code>{long_countdown}</code>\n"
        f"   {short_ex}: <code>{short_fr:+.4f}%</code> / {short_interval}   ⏱ <code>{short_countdown}</code>\n"
        f"{funding_emoji} Net funding per cycle: <b>{funding_gain:+.4f}%</b>\n"
        f"\n"
        f"🕒 <code>{ts}</code>"
    )


def format_heartbeat(data: dict[str, dict | None]) -> str:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = [f"💓 <b>Price Scanner heartbeat</b>", f"🕒 <code>{ts}</code>", ""]
    for name, d in data.items():
        if d is None:
            lines.append(f"❌ {name}: error")
            continue
        btc = d.get("BTCUSDT")
        cnt = len(d)
        if btc:
            lines.append(f"✅ {name}: BTC <code>{btc['price']}</code>  ({cnt} symbols)")
        else:
            lines.append(f"✅ {name}: {cnt} symbols")
    valid = [d for d in data.values() if d]
    if len(valid) >= 2:
        common_all = set(valid[0].keys())
        for d in valid[1:]:
            common_all &= set(d.keys())
        lines.append("")
        lines.append(f"🔗 Common across all: <b>{len(common_all)}</b>")
    return "\n".join(lines)


# ---------- TELEGRAM ----------

def send_telegram(cfg: dict, text: str) -> bool:
    url = f"https://api.telegram.org/bot{cfg['telegram_bot_token']}/sendMessage"
    payload = {
        "chat_id": cfg["telegram_chat_id"],
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        r = requests.post(url, json=payload, timeout=HTTP_TIMEOUT)
        if r.status_code != 200:
            log(f"[ERR] Telegram HTTP {r.status_code}: {r.text[:200]}")
            return False
        return True
    except requests.RequestException as e:
        log(f"[ERR] Telegram: {type(e).__name__}: {e}")
        return False


# ---------- CSV ----------

def init_csv():
    if not CSV_PATH.exists():
        with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "datetime", "symbol", "pair",
                "long_exchange", "long_price", "long_funding_pct", "long_interval",
                "short_exchange", "short_price", "short_funding_pct", "short_interval",
                "price_spread_pct", "funding_spread_pct", "potential_profit_pct",
            ])


def log_signal(symbol: str,
               long_ex: str, long_entry: dict,
               short_ex: str, short_entry: dict,
               price_spread_pct: float, funding_spread_pct: float):
    long_price = long_entry["price"]
    short_price = short_entry["price"]
    potential_profit = price_spread_pct + funding_spread_pct

    pair = f"{long_ex}-{short_ex}"
    with open(CSV_PATH, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            symbol, pair,
            long_ex, f"{long_price}", f"{long_entry['funding_rate']*100:+.6f}",
            format_interval(long_entry.get("interval_min", 480)),
            short_ex, f"{short_price}", f"{short_entry['funding_rate']*100:+.6f}",
            format_interval(short_entry.get("interval_min", 480)),
            f"{price_spread_pct:.6f}", f"{funding_spread_pct:+.6f}", f"{potential_profit:+.6f}",
        ])


# ---------- PAIR SCANNING ----------

def scan_pair(exchange_a: str, data_a: dict, exchange_b: str, data_b: dict) -> list[tuple]:
    common = set(data_a.keys()) & set(data_b.keys())
    now_ms = int(time.time() * 1000)
    results = []
    for symbol in common:
        a = data_a[symbol]
        b = data_b[symbol]

        # Filter out "dead" contracts: if next_funding_ts is 0 or in the past,
        # it's either delisted or a failed funding request. Critical for price
        # spread scanning — delisted contracts often serve stale prices, which
        # would produce phantom signals.
        a_next = a.get("next_funding_ts", 0)
        b_next = b.get("next_funding_ts", 0)
        if not a_next or a_next < now_ms:
            continue
        if not b_next or b_next < now_ms:
            continue

        a_price = a["price"]
        b_price = b["price"]
        if a_price <= 0 or b_price <= 0:
            continue

        # Long side = cheaper price, short side = more expensive
        if a_price < b_price:
            long_ex, long_e, short_ex, short_e = exchange_a, a, exchange_b, b
        else:
            long_ex, long_e, short_ex, short_e = exchange_b, b, exchange_a, a

        # Price spread (always positive by construction)
        price_spread_pct = (short_e["price"] - long_e["price"]) / long_e["price"] * 100

        if price_spread_pct < PRICE_SPREAD_THRESHOLD:
            continue

        # Net funding per cycle: short receives short_fr, long pays long_fr
        # → net = short_fr - long_fr (in %)
        long_fr_pct = long_e["funding_rate"] * 100
        short_fr_pct = short_e["funding_rate"] * 100
        funding_spread_pct = short_fr_pct - long_fr_pct

        # Filter by potential profit (price + funding)
        potential_profit = price_spread_pct + funding_spread_pct
        if potential_profit < MIN_POTENTIAL_PROFIT:
            continue

        results.append((symbol, long_ex, long_e, short_ex, short_e,
                        price_spread_pct, funding_spread_pct))

    # Sort by price spread (primary trigger)
    results.sort(key=lambda x: x[5], reverse=True)
    return results


# ---------- MAIN LOOP ----------

def main():
    cfg = load_config()
    init_csv()

    log(f"[*] Starting. Exchanges: {list(EXCHANGES.keys())}")
    log(f"[*] Spread threshold: {PRICE_SPREAD_THRESHOLD}%, re-step: {RESIGNAL_STEP}%, scan: {SCAN_INTERVAL}s")
    log(f"[*] CSV log: {CSV_PATH}")
    start_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    send_telegram(cfg, (
        f"🚀 <b>Price Spread Scanner started</b>\n"
        f"🕒 <code>{start_ts}</code>\n"
        f"🏦 Exchanges: {', '.join(EXCHANGES.keys())}\n"
        f"📊 Spread threshold: {PRICE_SPREAD_THRESHOLD}%\n"
        f"💵 Min potential profit: {MIN_POTENTIAL_PROFIT}%\n"
        f"🔁 Re-signal step: {RESIGNAL_STEP}%\n"
        f"✅ Close threshold: {SPREAD_CLOSE_THRESHOLD}%\n"
        f"⏱ Interval: {SCAN_INTERVAL}s"
    ))

    # (symbol, frozenset of pair) -> active signal state:
    #   {
    #     "last_sent_spread": float,   # last sent spread (for re-signal step)
    #     "peak_spread": float,        # maximum spread over signal lifetime
    #     "long_ex": str, "short_ex": str,  # sides from ORIGINAL signal
    #     "long_entry": dict, "short_entry": dict,  # latest data from those exchanges
    #   }
    active_signals: dict[tuple, dict] = {}

    binance_intervals = fetch_binance_intervals()
    log(f"[*] Binance intervals: {len(binance_intervals)} non-default")
    next_intervals_refresh = time.time() + INTERVAL_REFRESH
    next_heartbeat = time.time() + HEARTBEAT_INTERVAL

    try:
        while True:
            loop_start = time.time()

            if time.time() >= next_intervals_refresh:
                new_intervals = fetch_binance_intervals()
                if new_intervals:
                    binance_intervals = new_intervals
                next_intervals_refresh = time.time() + INTERVAL_REFRESH

            all_data = fetch_all_exchanges()

            if all_data.get("Binance"):
                for sym, entry in all_data["Binance"].items():
                    entry["interval_min"] = binance_intervals.get(sym, 480)

            pairs_scanned = []
            all_signals = []
            pair_names = list(EXCHANGES.keys())
            for ex_a, ex_b in combinations(pair_names, 2):
                data_a = all_data.get(ex_a)
                data_b = all_data.get(ex_b)
                if not data_a or not data_b:
                    continue
                signals = scan_pair(ex_a, data_a, ex_b, data_b)
                pair_key = frozenset({ex_a, ex_b})
                pairs_scanned.append((ex_a, ex_b, len(signals)))
                for sig in signals:
                    all_signals.append((pair_key, sig))

            # Map of active signals from current scan: state_key -> signal
            current_signals: dict[tuple, tuple] = {}
            for pair_key, sig in all_signals:
                symbol = sig[0]
                current_signals[(symbol, pair_key)] = (pair_key, sig)

            # --- Close check for already-active signals ---
            closed = 0
            for state_key in list(active_signals.keys()):
                symbol, pair_key = state_key
                state = active_signals[state_key]

                # Check if symbol is STILL present on both exchanges of this pair
                ex_a, ex_b = tuple(pair_key)
                data_a = all_data.get(ex_a)
                data_b = all_data.get(ex_b)

                # If either exchange didn't respond at all — can't judge state,
                # keep signal active until the next cycle
                if data_a is None or data_b is None:
                    continue

                # Symbol disappeared from one exchange (delisted / failed sanity) —
                # silently drop state, do NOT send close (this isn't a real convergence)
                if symbol not in data_a or symbol not in data_b:
                    del active_signals[state_key]
                    log(f"[DROP] {symbol} [{ex_a}-{ex_b}] symbol disappeared from one exchange")
                    continue

                a = data_a[symbol]
                b = data_b[symbol]
                a_price = a["price"]
                b_price = b["price"]
                if a_price <= 0 or b_price <= 0:
                    continue

                # Compute current spread (absolute value)
                if a_price < b_price:
                    current_spread = (b_price - a_price) / a_price * 100
                else:
                    current_spread = (a_price - b_price) / b_price * 100

                # Spread dropped below close threshold — send "closed" notification
                if current_spread < SPREAD_CLOSE_THRESHOLD:
                    # Sides come from the ORIGINAL signal (not from current price
                    # relation — prices may have flipped, but the user is holding
                    # a position in the original direction)
                    orig_long_ex = state["long_ex"]
                    orig_short_ex = state["short_ex"]
                    long_entry = data_a[symbol] if ex_a == orig_long_ex else data_b[symbol]
                    short_entry = data_b[symbol] if ex_b == orig_short_ex else data_a[symbol]

                    msg = format_close_signal(
                        symbol, orig_long_ex, long_entry,
                        orig_short_ex, short_entry,
                        current_spread, state["peak_spread"],
                    )
                    if send_telegram(cfg, msg):
                        closed += 1
                        log(f"[CLS] {symbol} [{orig_long_ex}/long {orig_short_ex}/short] "
                            f"spread={current_spread:.4f}% (peak was {state['peak_spread']:.4f}%)")
                        del active_signals[state_key]
                        time.sleep(0.3)

            # --- Process new/updated signals ---
            sent = 0
            for pair_key, (symbol, long_ex, long_e, short_ex, short_e,
                           price_spread_pct, funding_spread_pct) in all_signals:
                state_key = (symbol, pair_key)
                state = active_signals.get(state_key)
                prev = state["last_sent_spread"] if state else None

                if prev is None:
                    is_update, should_send = False, True
                elif abs(price_spread_pct - prev) >= RESIGNAL_STEP:
                    is_update, should_send = True, True
                else:
                    should_send = False

                if not should_send:
                    # Still update peak (for future close signal)
                    if state and price_spread_pct > state["peak_spread"]:
                        state["peak_spread"] = price_spread_pct
                    continue

                msg = format_signal(
                    symbol, long_ex, long_e, short_ex, short_e,
                    price_spread_pct, funding_spread_pct,
                    is_update=is_update, prev_spread=prev,
                )
                if send_telegram(cfg, msg):
                    log_signal(symbol, long_ex, long_e, short_ex, short_e,
                               price_spread_pct, funding_spread_pct)
                    # Update / create state
                    if state is None:
                        active_signals[state_key] = {
                            "last_sent_spread": price_spread_pct,
                            "peak_spread": price_spread_pct,
                            "long_ex": long_ex,
                            "short_ex": short_ex,
                        }
                    else:
                        state["last_sent_spread"] = price_spread_pct
                        if price_spread_pct > state["peak_spread"]:
                            state["peak_spread"] = price_spread_pct
                    sent += 1
                    tag = "UPD" if is_update else "SIG"
                    delta_str = f" Δ={price_spread_pct - prev:+.4f}%" if prev is not None else ""
                    log(f"[{tag}] {symbol} [{long_ex}/long {short_ex}/short] "
                        f"price={price_spread_pct:.4f}%{delta_str} fund={funding_spread_pct:+.4f}%")
                    time.sleep(0.3)

            summary = ", ".join(f"{a}-{b}:{n}" for a, b, n in pairs_scanned)
            log(f"[scan] {summary} | sent={sent} closed={closed} active={len(active_signals)}")

            if time.time() >= next_heartbeat:
                send_telegram(cfg, format_heartbeat(all_data))
                log(f"[HB ] heartbeat sent")
                next_heartbeat = time.time() + HEARTBEAT_INTERVAL

            elapsed = time.time() - loop_start
            time.sleep(max(0, SCAN_INTERVAL - elapsed))

    except KeyboardInterrupt:
        print()
        stop_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        send_telegram(cfg, f"🛑 <b>Price Scanner stopped</b>\n🕒 <code>{stop_ts}</code>")
        log("[*] Stopped.")


if __name__ == "__main__":
    main()
