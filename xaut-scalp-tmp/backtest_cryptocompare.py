"""
Backtest Liquidity Sweep Scalp strategy for XAUT/USDT using CryptoCompare
(CoinDesk Data) historical OHLCV API instead of Gate.io/Binance.

API docs: https://min-api.cryptocompare.com/documentation
No API key required for basic historical endpoints (rate-limited but workable
for a one-off backtest pull). If you have a free CryptoCompare API key, set
CC_API_KEY below for higher rate limits.

Endpoints used:
  - histominute : https://min-api.cryptocompare.com/data/v2/histominute
  - histohour   : https://min-api.cryptocompare.com/data/v2/histohour

NOTE: histominute retention is typically short (often just a handful of days)
regardless of provider -- this is an industry-wide limitation of free-tier
minute-level data, not specific to any one exchange. histohour goes back much
further (can reach the asset's listing date via toTs pagination).

Usage:
    python3 backtest_cryptocompare.py 1m
    python3 backtest_cryptocompare.py 5m
    python3 backtest_cryptocompare.py 15m
    python3 backtest_cryptocompare.py 1h
"""

import sys
import time
import json
import os
import requests
import pandas as pd
import numpy as np
from datetime import datetime, timezone

CC_API_KEY = ""  # optional: paste a free key from cryptocompare.com here

BASE_HISTOMINUTE = "https://min-api.cryptocompare.com/data/v2/histominute"
BASE_HISTOHOUR = "https://min-api.cryptocompare.com/data/v2/histohour"

FSYM = "XAUT"
TSYM = "USDT"
REQUEST_LIMIT = 2000  # CryptoCompare max points per call

# How many pages to attempt pulling backward before stopping
MAX_PAGES = {
    "1m": 10,   # 10 * 2000 min = ~13.9 days max attempt (retention will likely cut this short)
    "5m": 10,
    "15m": 10,
    "1h": 20,   # 20 * 2000 hours = ~45,600 hours = ~5.2 years max attempt
}

OUT_DIR = "results"
CACHE_DIR = "cache"
os.makedirs(OUT_DIR, exist_ok=True)
os.makedirs(CACHE_DIR, exist_ok=True)

REQUEST_SLEEP = 1.0       # seconds between successful requests
RATE_LIMIT_SLEEP = 65     # seconds to wait after hitting a rate limit
MAX_RATE_LIMIT_RETRIES = 5


class RateLimitError(Exception):
    pass


def cc_request(url, params):
    headers = {}
    if CC_API_KEY:
        headers["authorization"] = f"Apikey {CC_API_KEY}"
    r = requests.get(url, params=params, headers=headers, timeout=20)
    r.raise_for_status()
    data = r.json()
    if data.get("Response") == "Error":
        msg = data.get("Message", "")
        if "rate limit" in msg.lower():
            raise RateLimitError(msg)
        raise RuntimeError(f"CryptoCompare error: {msg}")
    return data["Data"]


def cc_request_with_retry(url, params):
    for attempt in range(MAX_RATE_LIMIT_RETRIES):
        try:
            return cc_request(url, params)
        except RateLimitError as e:
            wait = RATE_LIMIT_SLEEP * (attempt + 1)
            print(f"    rate limited ({e}) -- waiting {wait}s before retry "
                  f"({attempt + 1}/{MAX_RATE_LIMIT_RETRIES})...")
            time.sleep(wait)
    raise RuntimeError("Gave up after repeated rate-limit errors.")


def cache_path(tf: str) -> str:
    return os.path.join(CACHE_DIR, f"candles_{tf}.csv")


def load_cache(tf: str) -> pd.DataFrame:
    path = cache_path(tf)
    if not os.path.exists(path):
        return pd.DataFrame(columns=["timestamp", "open", "high", "low", "close", "volume"])
    df = pd.read_csv(path, parse_dates=["timestamp"])
    if df["timestamp"].dt.tz is None:
        df["timestamp"] = df["timestamp"].dt.tz_localize("UTC")
    return df


def save_cache(tf: str, df: pd.DataFrame):
    df.to_csv(cache_path(tf), index=False)


def fetch_candles(tf: str, refresh: bool = True) -> pd.DataFrame:
    """
    Fetch candles for timeframe `tf`, using a local CSV cache so repeated runs
    (across 1m/5m/15m/1h) don't re-pull data that's already been fetched.

    On each call:
      1. Load whatever is cached.
      2. If refresh=True, pull forward from the cache's latest candle to now
         (cheap -- usually 0-1 pages).
      3. If the cache is empty, paginate backward from now until the API
         stops returning new data or MAX_PAGES is hit (first-time full pull).

    tf: "1m", "5m", "15m", "1h"
    For 5m/15m we use histominute with aggregate=5/15 (still bound by minute
    retention window upstream).
    """
    if tf == "1h":
        url, aggregate, max_pages = BASE_HISTOHOUR, 1, MAX_PAGES["1h"]
    elif tf == "15m":
        url, aggregate, max_pages = BASE_HISTOMINUTE, 15, MAX_PAGES["15m"]
    elif tf == "5m":
        url, aggregate, max_pages = BASE_HISTOMINUTE, 5, MAX_PAGES["5m"]
    elif tf == "1m":
        url, aggregate, max_pages = BASE_HISTOMINUTE, 1, MAX_PAGES["1m"]
    else:
        raise ValueError(f"Unsupported tf: {tf}")

    cached = load_cache(tf)

    if len(cached) > 0 and refresh:
        # Incremental forward fetch from the last cached candle to now.
        last_ts = int(cached["timestamp"].iloc[-1].timestamp())
        new_rows = []
        to_ts = None
        for page in range(max_pages):
            params = {"fsym": FSYM, "tsym": TSYM, "limit": REQUEST_LIMIT, "aggregate": aggregate}
            if to_ts is not None:
                params["toTs"] = to_ts
            data = cc_request_with_retry(url, params)
            rows = data.get("Data", [])
            if not rows:
                break
            fresh = [r for r in rows if r["time"] > last_ts]
            new_rows = fresh + new_rows
            earliest = rows[0]["time"]
            print(f"  [refresh page {page}] got {len(rows)} candles, {len(fresh)} newer than cache")
            if earliest <= last_ts:
                break
            to_ts = earliest - 1
            time.sleep(REQUEST_SLEEP)

        if new_rows:
            df_new = pd.DataFrame(new_rows)
            df_new["timestamp"] = pd.to_datetime(df_new["time"], unit="s", utc=True)
            df_new = df_new.rename(columns={"volumefrom": "volume"})
            df_new = df_new[["timestamp", "open", "high", "low", "close", "volume"]]
            cached = pd.concat([cached, df_new], ignore_index=True)
            cached = cached.drop_duplicates(subset="timestamp").sort_values("timestamp").reset_index(drop=True)
            save_cache(tf, cached)
        print(f"  cache for {tf}: {len(cached)} candles total "
              f"({cached['timestamp'].iloc[0]} -> {cached['timestamp'].iloc[-1]})")
        return cached

    if len(cached) > 0 and not refresh:
        return cached

    # First-time full backward pull.
    all_rows = []
    to_ts = None  # None = now

    for page in range(max_pages):
        params = {"fsym": FSYM, "tsym": TSYM, "limit": REQUEST_LIMIT, "aggregate": aggregate}
        if to_ts is not None:
            params["toTs"] = to_ts

        try:
            data = cc_request_with_retry(url, params)
        except Exception as e:
            print(f"  [page {page}] request failed: {e}")
            break

        rows = data.get("Data", [])
        if not rows:
            print(f"  [page {page}] no more data returned, stopping.")
            break

        # Filter out zero-volume placeholder candles CryptoCompare sometimes
        # returns when there's no real history before the asset existed
        real_rows = [r for r in rows if not (r["open"] == 0 and r["close"] == 0 and r["volumefrom"] == 0)]

        all_rows = real_rows + all_rows
        earliest = rows[0]["time"]
        latest = rows[-1]["time"]
        print(f"  [page {page}] got {len(rows)} candles "
              f"({datetime.fromtimestamp(earliest, tz=timezone.utc)} -> "
              f"{datetime.fromtimestamp(latest, tz=timezone.utc)}), "
              f"{len(real_rows)} non-empty")

        if len(real_rows) == 0:
            print("  reached asset listing / no earlier data, stopping.")
            break

        to_ts = earliest - 1
        time.sleep(REQUEST_SLEEP)

    if not all_rows:
        raise RuntimeError("No candle data returned at all.")

    df = pd.DataFrame(all_rows)
    df = df.drop_duplicates(subset="time").sort_values("time").reset_index(drop=True)
    df["timestamp"] = pd.to_datetime(df["time"], unit="s", utc=True)
    df = df.rename(columns={"volumefrom": "volume"})
    df = df[["timestamp", "open", "high", "low", "close", "volume"]]
    save_cache(tf, df)
    return df


# ---------------------------------------------------------------------------
# Strategy logic (same as backtest.py / backtest_gate_spot.py)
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


def htf_trend_at(ts, htf_df):
    idx = htf_df["timestamp"].searchsorted(ts, side="right") - 1
    if idx < 0:
        return None
    return htf_df["supertrend_dir"].iloc[idx]


def swing_levels(df15: pd.DataFrame, window: int = 20):
    df15 = df15.copy()
    df15["swing_high"] = df15["high"].rolling(window).max()
    df15["swing_low"] = df15["low"].rolling(window).min()
    return df15


def level_at(ts, df15):
    idx = df15["timestamp"].searchsorted(ts, side="right") - 1
    if idx < 0:
        return None, None
    return df15["swing_high"].iloc[idx], df15["swing_low"].iloc[idx]


def run_backtest(exec_tf: str, df_exec: pd.DataFrame, df_15m: pd.DataFrame, df_1h: pd.DataFrame):
    df_1h = compute_supertrend(df_1h, 10, 3.0)
    df_15m = swing_levels(df_15m, 20)

    max_hold = 45 if exec_tf == "1m" else 9
    buffer_pct = 0.0005

    trades = []
    in_position = False
    pos = {}

    for i in range(1, len(df_exec)):
        row = df_exec.iloc[i]
        ts = row["timestamp"]

        if in_position:
            bars_held = i - pos["entry_idx"]
            exit_price = None
            exit_reason = None

            if pos["side"] == "long":
                if row["low"] <= pos["sl"]:
                    exit_price, exit_reason = pos["sl"], "SL"
                elif row["high"] >= pos["tp"]:
                    exit_price, exit_reason = pos["tp"], "TP"
            else:
                if row["high"] >= pos["sl"]:
                    exit_price, exit_reason = pos["sl"], "SL"
                elif row["low"] <= pos["tp"]:
                    exit_price, exit_reason = pos["tp"], "TP"

            if exit_price is None and bars_held >= max_hold:
                exit_price, exit_reason = row["close"], "TIMEOUT"

            if exit_price is not None:
                risk = abs(pos["entry"] - pos["sl"])
                if pos["side"] == "long":
                    pnl_r = (exit_price - pos["entry"]) / risk if risk > 0 else 0
                else:
                    pnl_r = (pos["entry"] - exit_price) / risk if risk > 0 else 0
                trades.append({
                    "entry_time": pos["entry_time"], "exit_time": ts,
                    "side": pos["side"], "entry": pos["entry"], "sl": pos["sl"],
                    "tp": pos["tp"], "exit": exit_price, "exit_reason": exit_reason,
                    "pnl_r": pnl_r, "bars_held": bars_held,
                })
                in_position = False
                pos = {}
            continue

        swing_high, swing_low = level_at(ts, df_15m)
        if swing_high is None or pd.isna(swing_high):
            continue
        trend = htf_trend_at(ts, df_1h)
        if trend is None:
            continue

        candle_range = row["high"] - row["low"]
        if candle_range <= 0:
            continue

        if trend == 1 and row["low"] < swing_low:
            wick = row["close"] - row["low"]
            if row["close"] > swing_low and (wick / candle_range) >= 0.5:
                entry = row["close"]
                sl = row["low"] * (1 - buffer_pct)
                risk = entry - sl
                tp = entry + 1.5 * risk
                in_position = True
                pos = {"side": "long", "entry": entry, "sl": sl, "tp": tp,
                       "entry_time": ts, "entry_idx": i}
                continue

        if trend == -1 and row["high"] > swing_high:
            wick = row["high"] - row["close"]
            if row["close"] < swing_high and (wick / candle_range) >= 0.5:
                entry = row["close"]
                sl = row["high"] * (1 + buffer_pct)
                risk = sl - entry
                tp = entry - 1.5 * risk
                in_position = True
                pos = {"side": "short", "entry": entry, "sl": sl, "tp": tp,
                       "entry_time": ts, "entry_idx": i}
                continue

    trades_df = pd.DataFrame(trades)
    trades_csv = os.path.join(OUT_DIR, f"trades_{exec_tf}_cryptocompare.csv")
    trades_df.to_csv(trades_csv, index=False)

    if len(trades_df) == 0:
        summary = {"exec_tf": exec_tf, "total_trades": 0, "note": "No trades generated."}
    else:
        wins = trades_df[trades_df["pnl_r"] > 0]
        losses = trades_df[trades_df["pnl_r"] <= 0]
        gross_win = wins["pnl_r"].sum()
        gross_loss = abs(losses["pnl_r"].sum())
        profit_factor = (gross_win / gross_loss) if gross_loss > 0 else float("inf")
        cum = trades_df["pnl_r"].cumsum()
        running_max = cum.cummax()
        drawdown = (cum - running_max).min()

        summary = {
            "exec_tf": exec_tf,
            "total_trades": int(len(trades_df)),
            "win_rate_pct": round(100 * len(wins) / len(trades_df), 2),
            "profit_factor": round(profit_factor, 3) if profit_factor != float("inf") else "inf",
            "total_r": round(trades_df["pnl_r"].sum(), 3),
            "avg_r_per_trade": round(trades_df["pnl_r"].mean(), 4),
            "max_drawdown_r": round(drawdown, 3),
            "exit_reason_counts": trades_df["exit_reason"].value_counts().to_dict(),
            "date_range": {
                "from": str(df_exec["timestamp"].iloc[0]),
                "to": str(df_exec["timestamp"].iloc[-1]),
            },
        }

    summary_path = os.path.join(OUT_DIR, f"summary_{exec_tf}_cryptocompare.json")
    with open(summary_path, "w") as f:
        json.dump(summary, f, indent=2, default=str)

    print(json.dumps(summary, indent=2, default=str))
    return summary


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("1m", "5m", "15m", "1h"):
        print("Usage: python3 backtest_cryptocompare.py [1m|5m|15m|1h]")
        sys.exit(1)

    exec_tf = sys.argv[1]

    print(f"Fetching {exec_tf} exec candles from CryptoCompare...")
    df_exec = fetch_candles(exec_tf)
    print(f"  -> {len(df_exec)} candles total, "
          f"{df_exec['timestamp'].iloc[0]} to {df_exec['timestamp'].iloc[-1]}")

    print("Fetching 15m candles (swing levels)...")
    df_15m = fetch_candles("15m")
    print(f"  -> {len(df_15m)} candles total")

    print("Fetching 1h candles (trend filter)...")
    df_1h = fetch_candles("1h")
    print(f"  -> {len(df_1h)} candles total")

    run_backtest(exec_tf, df_exec, df_15m, df_1h)


if __name__ == "__main__":
    main()
