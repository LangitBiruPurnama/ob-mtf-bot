"""
XAUUSD (Gate.io CFD/TradFi "metals" product) Liquidity Sweep Scalp -- 24/7
PAPER TRADING bot.

MIGRATED 2026-12-09: previously read XAUT_USDT perpetual futures candles.
Now reads LIVE candles from Gate.io's TradFi/CFD public endpoint
(GET /tradfi/symbols/XAUUSD/klines, no API key needed for market data),
since XAUUSD is the reference most traders actually use for gold, unlike
the XAUT token. Simulates trades against a virtual balance -- NO REAL
ORDERS ARE EVER PLACED. Safe to run alongside your other bots on the VPS.

IMPORTANT: the TradFi klines endpoint only offers kline_type in
{1m, 15m, 1h, 4h, 1d, 7d, 30d} -- there is no native 5m. The 5m exec
timeframe is built locally by resampling the fetched 1m candles
(see build_5m_from_1m()). 15m and 1h are fetched natively since the API
supports them directly. The strategy's same-state file (balance/position)
carries over unchanged -- this is a data-source swap, not a strategy reset.

Strategy (finalized 2026-12-02):
  - Exec TF        : 5m
  - Swing levels   : 15m, rolling 20-candle high/low
  - Trend filter   : 1h Supertrend(10, 3) -- long only if bullish, short only if bearish
  - Entry          : candle sweeps beyond swing level then closes back inside,
                     with wick >= 50% of candle range, aligned with 1h trend
  - Stop Loss      : beyond the sweep wick + 0.05% buffer
  - Take Profit    : fixed 1.5R
  - Max hold       : 9 x 5m candles (45 minutes), exits at market (candle close)
  - Position       : one trade at a time, no overlap
  - Paper balance  : starts at $100, risk 1% of current virtual balance per trade

State (open position, balance, last-processed-candle) persists to state.json
so a VPS reboot / service restart does NOT lose track of an open trade or
double-count history.

Run as a systemd service (see paper_trader.service) for 24/7 operation.

Usage:
    python3 paper_trader.py
"""

import json
import os
import time
import csv
from datetime import datetime, timezone

import requests
import pandas as pd

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

SYMBOL = "XAUUSD"
TRADFI_KLINES_URL = f"https://api.gateio.ws/api/v4/tradfi/symbols/{SYMBOL}/klines"

EXEC_INTERVAL = "5m"
SWING_INTERVAL = "15m"
TREND_INTERVAL = "1h"

SWING_WINDOW = 6              # loosened from 12 (2026-12-08): diagnostics showed
                               # swing_high/low go stale during a sustained trend
                               # (price moves away and never re-tests the old
                               # 12-candle extreme) -> sweep condition almost
                               # never fires. A tighter 6-candle (~1.5h) window
                               # keeps the level close to current price action.
ST_PERIOD = 10
ST_MULT = 3.0

WICK_RATIO_MIN = 0.35          # loosened from 0.5 (2026-12-05): less strict
                               # rejection-wick requirement -> more entries qualify

SL_BUFFER_PCT = 0.0005
TP_R = 1.5
MAX_HOLD_CANDLES = 9          # on the 5m exec TF -> 45 minutes

STARTING_BALANCE = 100.0
RISK_PCT = 0.01                # 1% of current virtual balance per trade

POLL_SECONDS = 30              # how often to check for a newly closed candle

STATE_FILE = "paper_state.json"
TRADES_CSV = "paper_trades.csv"
LOG_FILE = "paper_trader.log"

# How many candles to pull each poll (small, we only need recent history).
# "1m" is fetched at high volume because the 5m exec TF is built locally by
# resampling it (400 x 1m bars -> ~80 x 5m bars, comfortably above the 60
# we used to pull directly from the old futures 5m endpoint).
FETCH_LIMIT = {"1m": 400, "15m": 60, "1h": 60}


# ---------------------------------------------------------------------------
# Logging helper (prints to stdout AND appends to a log file -- systemd
# journal captures stdout automatically, the file is a convenient backup)
# ---------------------------------------------------------------------------

def log(msg: str):
    line = f"{datetime.now(timezone.utc).isoformat()}  {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a") as f:
        f.write(line + "\n")


# ---------------------------------------------------------------------------
# Data fetch
# ---------------------------------------------------------------------------

def fetch_tradfi_klines(kline_type: str, limit: int) -> pd.DataFrame:
    """Fetch candles from Gate.io's TradFi/CFD public klines endpoint.

    Response shape: {"data": {"list": [{"o","h","l","c","t"}, ...]},
    "label": "", "timestamp": ...}. A non-empty "label" means an error
    (e.g. "INVALID_ARGUMENT") -- raise so the caller's try/except logs it
    and retries next poll, same as an HTTP error would.
    """
    params = {"kline_type": kline_type, "limit": limit}
    r = requests.get(TRADFI_KLINES_URL, params=params, timeout=15)
    r.raise_for_status()
    payload = r.json()

    if payload.get("label"):
        raise RuntimeError(f"TradFi klines error: {payload.get('label')} - {payload.get('message')}")

    items = (payload.get("data") or {}).get("list") or []
    rows = [{
        "time": int(c["t"]), "open": float(c["o"]), "high": float(c["h"]),
        "low": float(c["l"]), "close": float(c["c"]), "volume": 0.0,  # TradFi klines carry no volume field
    } for c in items]

    df = pd.DataFrame(rows).drop_duplicates(subset="time").sort_values("time").reset_index(drop=True)
    df["timestamp"] = pd.to_datetime(df["time"], unit="s", utc=True)
    return df[["timestamp", "open", "high", "low", "close", "volume"]]


def build_5m_from_1m(df1m: pd.DataFrame) -> pd.DataFrame:
    """The TradFi klines endpoint has no native 5m, so build it by
    resampling 1m candles into 5-minute buckets aligned to the hour
    (:00/:05/:10/...). The final bucket may still be forming -- main()'s
    existing "closed = df5.iloc[-2]" logic already treats the last row as
    not-yet-closed, so no special handling is needed here."""
    if df1m.empty:
        return df1m
    df = df1m.set_index("timestamp").sort_index()
    df5 = (
        df.resample("5min", label="left", closed="left")
        .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
        .dropna(subset=["open"])
        .reset_index()
    )
    return df5[["timestamp", "open", "high", "low", "close", "volume"]]


# ---------------------------------------------------------------------------
# Strategy logic (same math as the backtests)
# ---------------------------------------------------------------------------

def compute_supertrend(df: pd.DataFrame, period: int = 10, multiplier: float = 3.0) -> pd.DataFrame:
    hl2 = (df["high"] + df["low"]) / 2
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - df["close"].shift()).abs(),
        (df["low"] - df["close"].shift()).abs(),
    ], axis=1).max(axis=1)
    atr = tr.ewm(alpha=1 / period, adjust=False).mean()

    upperband = hl2 + multiplier * atr
    lowerband = hl2 - multiplier * atr

    trend = pd.Series(index=df.index, dtype=int)
    final_upper = upperband.copy()
    final_lower = lowerband.copy()

    trend.iloc[0] = 1
    for i in range(1, len(df)):
        if df["close"].iloc[i] > final_upper.iloc[i - 1]:
            trend.iloc[i] = 1
        elif df["close"].iloc[i] < final_lower.iloc[i - 1]:
            trend.iloc[i] = -1
        else:
            trend.iloc[i] = trend.iloc[i - 1]
            if trend.iloc[i] == 1 and final_lower.iloc[i] < final_lower.iloc[i - 1]:
                final_lower.iloc[i] = final_lower.iloc[i - 1]
            if trend.iloc[i] == -1 and final_upper.iloc[i] > final_upper.iloc[i - 1]:
                final_upper.iloc[i] = final_upper.iloc[i - 1]

    df = df.copy()
    df["supertrend_dir"] = trend
    return df


def swing_levels(df15: pd.DataFrame, window: int = 20) -> pd.DataFrame:
    df15 = df15.copy()
    # IMPORTANT (fixed 2026-12-09): rolling(window).max()/.min() without a
    # shift includes the CURRENT bar itself in the window, which makes the
    # "swing_high"/"swing_low" level partly built from the very candle being
    # tested against it -- a candle can then almost never close beyond a
    # level that already contains its own extreme. A real liquidity level is
    # PRIOR structure: shift(1) excludes the current (still-open-at-eval-time)
    # bar, so the level reflects only what came before it, and a later candle
    # can genuinely "sweep" beyond it. This was the root cause of zero
    # entries for the first full week of paper trading.
    df15["swing_high"] = df15["high"].rolling(window).max().shift(1)
    df15["swing_low"] = df15["low"].rolling(window).min().shift(1)
    return df15


# ---------------------------------------------------------------------------
# State persistence
# ---------------------------------------------------------------------------

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {
        "balance": STARTING_BALANCE,
        "position": None,          # dict when open, None when flat
        "last_processed_candle": None,
        "entry_idx_time": None,
    }


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2, default=str)


def append_trade_row(row: dict):
    file_exists = os.path.exists(TRADES_CSV)
    with open(TRADES_CSV, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(row.keys()))
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def main():
    log("=== Paper trader starting ===")
    state = load_state()
    log(f"Loaded state: balance=${state['balance']:.2f}, "
        f"position={'OPEN' if state['position'] else 'FLAT'}")

    while True:
        try:
            df1m = fetch_tradfi_klines("1m", FETCH_LIMIT["1m"])
            df5 = build_5m_from_1m(df1m)
            df15 = fetch_tradfi_klines("15m", FETCH_LIMIT["15m"])
            df1h = fetch_tradfi_klines("1h", FETCH_LIMIT["1h"])

            if len(df5) < 2:
                time.sleep(POLL_SECONDS)
                continue

            # Only act on the latest FULLY CLOSED 5m candle (the second-to-last
            # row; the last row from the API may still be forming).
            closed = df5.iloc[-2]
            closed_ts = str(closed["timestamp"])

            if state["last_processed_candle"] == closed_ts:
                time.sleep(POLL_SECONDS)
                continue  # already handled this candle

            df1h = compute_supertrend(df1h, ST_PERIOD, ST_MULT)
            df15 = swing_levels(df15, SWING_WINDOW)

            # --- Manage an open position first ---
            if state["position"] is not None:
                pos = state["position"]
                exit_price = None
                exit_reason = None

                if pos["side"] == "long":
                    if closed["low"] <= pos["sl"]:
                        exit_price, exit_reason = pos["sl"], "SL"
                    elif closed["high"] >= pos["tp"]:
                        exit_price, exit_reason = pos["tp"], "TP"
                else:
                    if closed["high"] >= pos["sl"]:
                        exit_price, exit_reason = pos["sl"], "SL"
                    elif closed["low"] <= pos["tp"]:
                        exit_price, exit_reason = pos["tp"], "TP"

                pos["candles_held"] += 1
                if exit_price is None and pos["candles_held"] >= MAX_HOLD_CANDLES:
                    exit_price, exit_reason = closed["close"], "TIMEOUT"

                if exit_price is not None:
                    risk = abs(pos["entry"] - pos["sl"])
                    if pos["side"] == "long":
                        pnl_r = (exit_price - pos["entry"]) / risk if risk > 0 else 0
                    else:
                        pnl_r = (pos["entry"] - exit_price) / risk if risk > 0 else 0
                    pnl_usd = pos["risk_usd"] * pnl_r

                    state["balance"] += pnl_usd
                    log(f"EXIT {pos['side'].upper()} @ {exit_price:.4f} ({exit_reason}) "
                        f"| PnL: {pnl_r:+.2f}R (${pnl_usd:+.2f}) | Balance: ${state['balance']:.2f}")

                    append_trade_row({
                        "entry_time": pos["entry_time"], "exit_time": closed_ts,
                        "side": pos["side"], "entry": pos["entry"], "sl": pos["sl"],
                        "tp": pos["tp"], "exit": exit_price, "exit_reason": exit_reason,
                        "pnl_r": round(pnl_r, 4), "pnl_usd": round(pnl_usd, 4),
                        "balance_after": round(state["balance"], 4),
                    })
                    state["position"] = None
                else:
                    state["position"] = pos  # just update candles_held

            # --- Look for a new entry (only if flat) ---
            if state["position"] is None:
                idx15 = df15["timestamp"].searchsorted(closed["timestamp"], side="right") - 1
                idx1h = df1h["timestamp"].searchsorted(closed["timestamp"], side="right") - 1

                if idx15 < 0 or idx1h < 0:
                    log(f"DEBUG {closed_ts} skipped: idx15={idx15} idx1h={idx1h} "
                        f"(timestamp lookup failed -- check timeframe alignment)")
                else:
                    swing_high = df15["swing_high"].iloc[idx15]
                    swing_low = df15["swing_low"].iloc[idx15]
                    trend = df1h["supertrend_dir"].iloc[idx1h]
                    candle_range = closed["high"] - closed["low"]

                    if not (pd.notna(swing_high) and pd.notna(swing_low) and candle_range > 0):
                        log(f"DEBUG {closed_ts} skipped: swing_high={swing_high} "
                            f"swing_low={swing_low} candle_range={candle_range:.4f} (NaN or zero range)")
                    else:
                        side = None
                        entry = sl = tp = None

                        swept_low = closed["low"] < swing_low
                        swept_high = closed["high"] > swing_high
                        wick_long = (closed["close"] - closed["low"]) / candle_range if candle_range > 0 else 0
                        wick_short = (closed["high"] - closed["close"]) / candle_range if candle_range > 0 else 0

                        log(f"DEBUG {closed_ts} close={closed['close']:.3f} trend={trend} "
                            f"swing_low={swing_low:.3f} swing_high={swing_high:.3f} "
                            f"swept_low={swept_low} swept_high={swept_high} "
                            f"wick_long={wick_long:.2f} wick_short={wick_short:.2f} "
                            f"(need >= {WICK_RATIO_MIN})")

                        if trend == 1 and closed["low"] < swing_low:
                            wick = closed["close"] - closed["low"]
                            if closed["close"] > swing_low and (wick / candle_range) >= WICK_RATIO_MIN:
                                side = "long"
                                entry = closed["close"]
                                sl = closed["low"] * (1 - SL_BUFFER_PCT)
                                risk = entry - sl
                                tp = entry + TP_R * risk

                        elif trend == -1 and closed["high"] > swing_high:
                            wick = closed["high"] - closed["close"]
                            if closed["close"] < swing_high and (wick / candle_range) >= WICK_RATIO_MIN:
                                side = "short"
                                entry = closed["close"]
                                sl = closed["high"] * (1 + SL_BUFFER_PCT)
                                risk = sl - entry
                                tp = entry - TP_R * risk

                        if side is not None:
                            risk_usd = state["balance"] * RISK_PCT
                            state["position"] = {
                                "side": side, "entry": entry, "sl": sl, "tp": tp,
                                "entry_time": closed_ts, "candles_held": 0,
                                "risk_usd": risk_usd,
                            }
                            log(f"ENTRY {side.upper()} @ {entry:.4f} | SL: {sl:.4f} | TP: {tp:.4f} "
                                f"| Risk: ${risk_usd:.2f} | Balance: ${state['balance']:.2f}")

            state["last_processed_candle"] = closed_ts
            save_state(state)

        except Exception as e:
            log(f"ERROR in main loop: {e}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
