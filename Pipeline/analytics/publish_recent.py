"""Publish October–December analytics through the recorded backfill cutoff."""
import argparse
import logging
from datetime import datetime

from hourly_backfill import connect, ensure_results_db, publish, SOURCE, RESULTS


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--end", default="2026-12-23T19:00:00",
                        help="Exclusive UTC cutoff, aligned to an hour")
    args = parser.parse_args()
    end = datetime.fromisoformat(args.end)
    if end.tzinfo or end.minute or end.second or end.microsecond:
        parser.error("Use a UTC hour without an offset")
    year = end.year
    oct_start = datetime(year, 10, 1)
    nov_start = datetime(year, 11, 1)
    dec_start = datetime(year, 12, 1)
    if not dec_start < end <= datetime(year + 1, 1, 1):
        parser.error("Cutoff must be in December or at the start of January")
    periods = [(f"{year}-10", oct_start, nov_start),
               (f"{year}-11", nov_start, dec_start),
               (f"{year}-12", dec_start, end),
               (f"{year}-Q4", oct_start, end)]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ensure_results_db()
    source = connect(SOURCE)
    target = connect(RESULTS)
    try:
        publish(source, target, periods)
    finally:
        target.close()
        source.close()


if __name__ == "__main__":
    main()
