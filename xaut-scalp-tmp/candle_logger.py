"""
Multi-pair candle logger -- builds our OWN historical archive of 1m/5m/15m/1h
candles for XAUT plus the 26-coin signal_bot_gateio whitelist, from Gate.io's
live perpetual futures feed.

Why this exists: no external provider (Gate.io, Binance, CryptoCompare) keeps
more than ~7 days of minute-level history for a lot of these pairs -- the
only way to get a real, deep 1m/5m dataset is to record it ourselves, going
forward, and let it accumulate over time.

Design notes (important once you're logging 27 pairs x 4 timeframes = 108
streams instead of 1 pair x 4):
  - All streams are polled from a single sequential loop (no threads/async),
    paced by MIN_REQUEST_GAP so Gate.io never gets hit with a burst.
  - Each stream has its own next-due time; initial due times are staggered
    evenly across each timeframe's poll interval so all 27 pairs don't fire
    at once.
  - A 429 (rate limited) on one stream only backs off THAT stream
    (RATE_LIMIT_BACKOFF seconds) -- it never blocks or slows down the others.
  - Still intentionally decoupled from paper_trader.py: no trading logic, no
    shared state, negligible CPU/RAM -- safe to run 24/7 alongside the paper
    trader, signalbot, and papertrader.

Output files (append-only, never overwritten), one pair of files per coin
per timeframe, under candles/:
    candles/candles_<COIN>_1m.csv
    candles/candles_<COIN>_5m.csv
    candles/candles_<COIN>_15m.csv
    candles/candles_<COIN>_1h.csv

Each row: time,timestamp_utc,open,high,low,close,volume

Run as a systemd service (see candle-logger.service) for 24/7 operation.
"""

import os
import time
import csv
from datetime import datetime, timezone

import requests

# XAUT (already running) + the 26-coin whitelist from signal_bot_gateio's
# backtest (profit_factor >= 1.5 coins). Gate.io futures symbol = TICKER_USDT.
CONTRACTS = [
    "XAUT_USDT",
    "ZEC_USDT", "DOT_USDT", "XMR_USDT", "ARB_USDT", "WLFI_USDT",
    "ADA_USDT", "FRAX_USDT", "SHIB_USDT", "PUMP_USDT", "ETH_USDT",
    "DASH_USDT", "MNT_USDT", "KAS_USDT", "M_USDT", "ETC_USDT",
    "OKB_USDT", "AAVE_USDT", "TAO_USDT", "SUI_USDT", "AVAX_USDT",
    "BNB_USDT", "NIGHT_USDT", "VET_USDT", "TIA_USDT", "PENGU_USDT",
    "XTZ_USDT",
]

BASE_URL = "https://api.gateio.ws/api/v4/futures/usdt/candlesticks"

# interval -> (gate.io interval string, poll seconds, fetch limit)
TIMEFRAMES = {
    "1m":  {"gate_interval": "1m",  "poll_seconds": 20,  "limit": 5},
    "5m":  {"gate_interval": "5m",  "poll_seconds": 60,  "limit": 5},
    "15m": {"gate_interval": "15m", "poll_seconds": 180, "limit": 5},
    "1h":  {"gate_interval": "1h",  "poll_seconds": 600, "limit": 5},
}

MIN_REQUEST_GAP = 0.35     # seconds between any two Gate.io requests (paces ~2.8 req/s max)
RATE_LIMIT_BACKOFF = 30.0  # seconds a single stream waits after a 429 before retrying

CSV_DIR = "candles"
LOG_FILE = "candle_logger.log"


class RateLimitError(Exception):
    pass


def log(msg: str):
    line = f"{datetime.now(timezone.utc).isoformat()}  {msg}"
    print(line, flush=True)
    with open(LOG_FILE, "a") as f:
        f.write(line + "\n")


def fetch_candles(contract: str, gate_interval: str, limit: int):
    params = {"contract": contract, "interval": gate_interval, "limit": limit}
    r = requests.get(BASE_URL, params=params, timeout=15)
    if r.status_code == 429:
        raise RateLimitError(f"429 for {contract} {gate_interval}")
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


def csv_path(contract: str, tf: str) -> str:
    coin = contract.split("_")[0]
    return os.path.join(CSV_DIR, f"candles_{coin}_{tf}.csv")


def load_last_logged_time(contract: str, tf: str):
    path = csv_path(contract, tf)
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


def append_candle(contract: str, tf: str, row):
    os.makedirs(CSV_DIR, exist_ok=True)
    path = csv_path(contract, tf)
    file_exists = os.path.exists(path)
    with open(path, "a", newline="") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(["time", "timestamp_utc", "open", "high", "low", "close", "volume"])
        ts, o, h, l, c, v = row
        writer.writerow([ts, datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(), o, h, l, c, v])


def build_streams():
    streams = []
    for contract in CONTRACTS:
        for tf, cfg in TIMEFRAMES.items():
            streams.append({
                "contract": contract,
                "tf": tf,
                "cfg": cfg,
                "last_logged": load_last_logged_time(contract, tf),
                "next_due": 0.0,
            })

    # Stagger initial due times evenly across each timeframe's own poll
    # interval, so e.g. the 27 "1m" streams don't all fire in the same second.
    by_tf = {}
    for s in streams:
        by_tf.setdefault(s["tf"], []).append(s)

    now0 = time.time()
    for tf, group in by_tf.items():
        poll_seconds = group[0]["cfg"]["poll_seconds"]
        step = poll_seconds / len(group)
        for i, s in enumerate(group):
            s["next_due"] = now0 + i * step

    return streams


def main():
    log(f"=== Candle logger starting ({len(CONTRACTS)} pairs x {len(TIMEFRAMES)} timeframes "
        f"= {len(CONTRACTS) * len(TIMEFRAMES)} streams) ===")

    streams = build_streams()
    last_request_time = 0.0

    while True:
        now = time.time()
        due = [s for s in streams if now >= s["next_due"]]
        if not due:
            time.sleep(0.5)
            continue

        due.sort(key=lambda s: s["next_due"])
        s = due[0]

        # Pace requests so Gate.io never sees a burst, regardless of how many
        # streams happen to be due at the same moment.
        gap = time.time() - last_request_time
        if gap < MIN_REQUEST_GAP:
            time.sleep(MIN_REQUEST_GAP - gap)

        contract, tf, cfg = s["contract"], s["tf"], s["cfg"]
        last_request_time = time.time()

        try:
            rows = fetch_candles(contract, cfg["gate_interval"], cfg["limit"])
            s["next_due"] = time.time() + cfg["poll_seconds"]
        except RateLimitError as e:
            log(f"[{contract} {tf}] {e} -- backing off {RATE_LIMIT_BACKOFF:.0f}s")
            s["next_due"] = time.time() + RATE_LIMIT_BACKOFF
            continue
        except Exception as e:
            log(f"[{contract} {tf}] fetch failed: {e}")
            s["next_due"] = time.time() + cfg["poll_seconds"]
            continue

        if len(rows) < 2:
            continue

        # Only log candles strictly older than the most recent one returned
        # (the last row is the still-forming current candle).
        closed_rows = rows[:-1]

        new_count = 0
        for row in closed_rows:
            ts = row[0]
            if s["last_logged"] is None or ts > s["last_logged"]:
                append_candle(contract, tf, row)
                s["last_logged"] = ts
                new_count += 1

        if new_count:
            log(f"[{contract} {tf}] logged {new_count} new candle(s), "
                f"latest = {datetime.fromtimestamp(s['last_logged'], tz=timezone.utc).isoformat()}")


if __name__ == "__main__":
    main()
