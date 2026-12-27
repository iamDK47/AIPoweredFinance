"""Copy compact analytics to an existing Neon database without copying candles.

Set NEON_DATABASE_URL or DATABASE_URL in the local .env file before running.
Existing rows with the same period and asset keys are updated.
"""
import os
import tempfile
import argparse

import psycopg2
from psycopg2.extensions import parse_dsn

from hourly_backfill import connect, setup_results, RESULTS

TABLES = {
    "asset_metrics": (
        ["period", "ticker", "start_utc", "end_utc", "candle_count", "return_count",
         "return_pct", "hourly_volatility_pct", "annual_volatility_pct",
         "max_drawdown_pct", "quote_volume", "btc_correlation", "btc_beta"],
        ["period", "ticker"],
    ),
    "pair_metrics": (
        ["period", "ticker_a", "ticker_b", "observations", "correlation", "covariance"],
        ["period", "ticker_a", "ticker_b"],
    ),
}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="Roll back row updates after validation")
    parser.add_argument("--remove-q1-2026", action="store_true",
                        help="Remove January–March and Q1 2026 metrics from the target")
    args = parser.parse_args()
    url = os.getenv("NEON_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not url:
        raise SystemExit("Set NEON_DATABASE_URL or DATABASE_URL in the local .env file first.")
    if not (parse_dsn(url).get("host") or "").endswith(".neon.tech"):
        raise SystemExit("The configured destination is not a Neon hostname.")
    source = connect(RESULTS)
    target = psycopg2.connect(url, connect_timeout=15)
    try:
        source.set_client_encoding("UTF8")
        target.set_client_encoding("UTF8")
        setup_results(target)
        with source.cursor() as src, target.cursor() as dst:
            for table, (columns, keys) in TABLES.items():
                names = ", ".join(columns)
                key_names = ", ".join(keys)
                updates = ", ".join(f"{c}=EXCLUDED.{c}" for c in columns if c not in keys)
                stage = f"stage_{table}"
                dst.execute(f"CREATE TEMP TABLE {stage} (LIKE public.{table}) ON COMMIT DROP")
                with tempfile.TemporaryFile(mode="w+b") as data:
                    src.copy_expert(f"COPY (SELECT {names} FROM public.{table}) TO STDOUT", data)
                    data.seek(0)
                    dst.copy_expert(f"COPY {stage} ({names}) FROM STDIN", data)
                dst.execute(f"""INSERT INTO public.{table} ({names})
                    SELECT {names} FROM {stage} WHERE true
                    ON CONFLICT ({key_names}) DO UPDATE SET {updates}""")
                print(f"Prepared {dst.rowcount:,} rows for {table}")
            if args.remove_q1_2026:
                for table in TABLES:
                    dst.execute(f"DELETE FROM public.{table} WHERE period = ANY(%s)",
                                (["2026-01", "2026-02", "2026-03", "2026-Q1"],))
                    print(f"Removed {dst.rowcount:,} Q1 rows from {table}")
        if args.dry_run:
            target.rollback()
            print("Dry run complete. Row updates rolled back.")
        else:
            target.commit()
            print("Results sync committed.")
    except Exception:
        target.rollback()
        raise
    finally:
        target.close()
        source.close()


if __name__ == "__main__":
    main()
