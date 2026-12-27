"""Fetch hourly spot candles for the current and previous two UTC months."""
import csv
import logging
from datetime import datetime, timezone
from pathlib import Path

import requests

from hourly_backfill import connect, fetch_all, setup_source, stamp, utc_naive, HOUR, SOURCE


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    response = requests.get("https://data-api.binance.vision/api/v3/time", timeout=30)
    response.raise_for_status()
    server_ms = int(response.json()["serverTime"])
    end_ms = server_ms // HOUR * HOUR
    now = datetime.fromtimestamp(end_ms / 1000, timezone.utc)
    month_index = now.year * 12 + now.month - 1 - 2
    start = datetime(month_index // 12, month_index % 12 + 1, 1)
    start_ms = stamp(start)
    end = utc_naive(end_ms)
    logging.info("Fetching %s through %s UTC (exclusive)", start, end)
    conn = connect(SOURCE)
    try:
        setup_source(conn)
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT ticker FROM global_crypto_data ORDER BY ticker")
            tickers = [row[0] for row in cur.fetchall() if row[0]]
        failures = dict(fetch_all(conn, tickers, start_ms, end_ms))
        with conn.cursor() as cur:
            cur.execute("""SELECT ticker, count(*), min(open_time), max(open_time)
                FROM hourly_crypto_data WHERE ticker = ANY(%s)
                AND open_time >= %s AND open_time < %s GROUP BY ticker""",
                (tickers, start, end))
            coverage = {row[0]: row[1:] for row in cur.fetchall()}
        path = Path(__file__).resolve().parent / f"recent_coverage_{start:%Y%m}_{end:%Y%m%d%H}.csv"
        expected = (end_ms - start_ms) // HOUR
        with path.open("w", encoding="utf-8", newline="") as out:
            writer = csv.writer(out)
            writer.writerow(["ticker", "candles", "expected_hours", "first_utc", "last_utc", "fetch_error"])
            for ticker in tickers:
                count, first, last = coverage.get(ticker, (0, None, None))
                writer.writerow([ticker, count, expected, first, last, failures.get(ticker, "")])
        logging.info("Coverage report %s; %s/%s tickers have candles, %s fetch errors",
                     path, len(coverage), len(tickers), len(failures))
    finally:
        conn.close()


if __name__ == "__main__":
    main()
