"""
XAUTUSDT candle logger -- builds our OWN historical archive of 1m/5m/15m/1h
candles from Gate.io's live perpetual futures feed.

Why this exists: no external provider (Gate.io, Binance, CryptoCompare) keeps
more than ~7 days of minute-level history for XAUT/USDT -- it's simply too
niche a pair for them to retain deep granular data. The only way to get a
real, deep 1m/5m dataset for this pair is to start recording it ourselves,
going forward, and let it accumulate over time.

This script is intentionally dead simple and decoupled from paper_trader.py:
it does nothing but poll Gate.io and append each newly-CLOSED candle (one
that won't change anymore) to a per-timeframe CSV. It does not place trades,
does not read/write paper_trader's state, and uses negligible CPU/RAM -- safe
to run 24/7 alongside the paper trader and your other bots.

Output files (append-only, never overwritten):
    candles_1m.csv
    candles_5m.csv
    candles_15m.csv
    candles_1h.csv

Each row: timestamp,open,high,low,close,volume

Run as a systemd service (see candle-logger.service) for 24/7 operation.
"""

import os
import time
import csv
from datetime import datetime, timezone

import requests

CONTRACT = "XAUT_USDT"
BASE_URL = "https://api.gateio.ws/api/v4/futures/usdt/candlesticks"

# interval -> (gate.io interval string, poll seconds, fetch limit)
TIMEFRAMES = {
    "1m":  {"gate_interval": "1m",  "poll_seconds": 20,  "limit": 5},
    "5m":  {"gate_interval": "5m",  "poll_seconds": 60,  "limit": 5},
    "15m": {"gate_interval": "15m", "poll_seconds": 180, "limit": 5},
    "1h":  {"gate_interval": "1h",  "poll_seconds": 600, "limit": 5},
}

LOG_FILE = "candle_logger.log"


def log(msg: str):
    line = f"{datetime.now(timezone.utc).isoformat()}  {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a") as f:
        f.write(line + "\n")


def fetch_candles(gate_interval: str, limit: int):
    params = {"contract": CONTRACT, "interval": gate_interval, "limit": limit}
    r = requests.get(BASE_URL, params=params, timeout=15)
    r.raise_for_status()
    data = r.json()

    rows = []
    for c in data:
        if isinstance(c, dict):
            rows.append((int(c["t"]), float(c["o"]), float(c["h"]),
                         float(c["l"]), float(c["c"]), float(c.get("v", 0))))
        else:
            rows.append((int(c[0]), float(c[5]), float(c[3]), float(c[4]),
                         float(c[2]), float(c[1])))
    rows.sort(key=lambda x: x[0])
    return rows


def csv_path(tf: str) -> str:
    return f"candles_{tf}.csv"


def load_last_logged_time(tf: str):
    path = csv_path(tf)
    if not os.path.exists(path):
        return None
    last_time = None
    with open(path) as f:
        reader = csv.reader(f)
        next(reader, None)  # header
        for row in reader:
            if row:
                last_time = int(row[0])
    return last_time


def append_candle(tf: str, row):
    path = csv_path(tf)
    file_exists = os.path.exists(path)
    with open(path, "a", newline="") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(["time", "timestamp_utc", "open", "high", "low", "close", "volume"])
        ts, o, h, l, c, v = row
        writer.writerow([ts, datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(), o, h, l, c, v])


def main():
    log("=== Candle logger starting ===")
    last_logged = {tf: load_last_logged_time(tf) for tf in TIMEFRAMES}
    for tf, t in last_logged.items():
        log(f"  {tf}: last logged candle = "
            f"{datetime.fromtimestamp(t, tz=timezone.utc).isoformat() if t else 'none yet'}")

    next_poll = {tf: 0.0 for tf in TIMEFRAMES}

    while True:
        now = time.time()
        for tf, cfg in TIMEFRAMES.items():
            if now < next_poll[tf]:
                continue
            next_poll[tf] = now + cfg["poll_seconds"]

            try:
                rows = fetch_candles(cfg["gate_interval"], cfg["limit"])
            except Exception as e:
                log(f"[{tf}] fetch failed: {e}")
                continue

            if len(rows) < 2:
                continue

            # Only log candles strictly older than the most recent one returned
            # (the last row is the still-forming current candle).
            closed_rows = rows[:-1]

            new_count = 0
            for row in closed_rows:
                ts = row[0]
                if last_logged[tf] is None or ts > last_logged[tf]:
                    append_candle(tf, row)
                    last_logged[tf] = ts
                    new_count += 1

            if new_count:
                log(f"[{tf}] logged {new_count} new candle(s), "
                    f"latest = {datetime.fromtimestamp(last_logged[tf], tz=timezone.utc).isoformat()}")

        time.sleep(1)


if __name__ == "__main__":
    main()
