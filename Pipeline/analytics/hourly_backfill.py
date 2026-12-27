"""Backfill Binance spot hourly candles and publish compact analytics.

Run with Pipeline/venv/Scripts/python.exe Pipeline/analytics/hourly_backfill.py.
Source: distinct tickers in Crypto_Analytics.public.global_crypto_data.
All timestamps are UTC. No existing candle tables are modified.
"""
import argparse
import logging
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / '.env')
SOURCE = 'Crypto_Analytics'
RESULTS = 'Crypto_Analytics_Results'
BASE = 'https://data-api.binance.vision/api/v3/klines'
HOUR = 3_600_000
LOG = logging.getLogger(__name__)


def connect(name):
    return psycopg2.connect(host=os.getenv('DB_HOST', 'localhost'),
                            port=os.getenv('DB_PORT', '5432'),
                            user=os.getenv('DB_USER', 'postgres'), dbname=name,
                            password=os.getenv('DB_Password'), connect_timeout=10)


def stamp(dt):
    return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)


def utc_naive(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).replace(tzinfo=None)


def get_batch(session, params):
    for attempt in range(6):
        try:
            response = session.get(BASE, params=params, timeout=30)
        except requests.RequestException:
            if attempt == 5:
                raise
            time.sleep(min(2 ** attempt, 30))
            continue
        if response.status_code in (418, 429):
            delay = int(response.headers.get('Retry-After', '60'))
            if response.status_code == 418:
                raise RuntimeError(f'Binance IP ban; retry after {delay}s')
            time.sleep(max(delay, 1))
            continue
        if response.status_code >= 500:
            time.sleep(min(2 ** attempt, 30))
            continue
        if response.status_code == 400 and response.json().get('code') == -1121:
            return None
        response.raise_for_status()
        time.sleep(0.15)
        return response.json()
    raise RuntimeError('Binance retries exhausted')


def setup_source(conn):
    with conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS hourly_crypto_data (
            ticker text NOT NULL, open_time timestamp NOT NULL,
            open numeric NOT NULL, high numeric NOT NULL, low numeric NOT NULL,
            close numeric NOT NULL, coin_volume numeric NOT NULL,
            quote_asset_volume numeric NOT NULL, total_trades integer NOT NULL,
            market_buy_volume numeric NOT NULL, market_buy_quote_volume numeric NOT NULL,
            delta numeric NOT NULL, close_time timestamp NOT NULL,
            PRIMARY KEY (ticker, open_time))""")
    conn.commit()


def fetch_all(conn, tickers, start, end):
    failed = []
    session = requests.Session()
    try:
        for number, ticker in enumerate(tickers, 1):
            cursor = start
            count = 0
            try:
                while cursor < end:
                    batch = get_batch(session, dict(symbol=ticker, interval='1h',
                                      startTime=cursor, endTime=end - 1, limit=1000))
                    if batch is None:
                        failed.append((ticker, 'invalid or delisted symbol'))
                        break
                    if not batch:
                        break
                    rows = []
                    for b in batch:
                        if not cursor <= int(b[0]) < end:
                            raise ValueError('Unexpected candle timestamp')
                        from decimal import Decimal
                        delta = 2 * Decimal(b[9]) - Decimal(b[5])
                        rows.append((ticker, utc_naive(b[0]), b[1], b[2], b[3],
                                     b[4], b[5], b[7], b[8], b[9], b[10],
                                     delta, utc_naive(b[6])))
                    next_cursor = int(batch[-1][0]) + HOUR
                    if next_cursor <= cursor:
                        raise ValueError('Pagination did not advance')
                    with conn.cursor() as cur:
                        execute_values(cur, """INSERT INTO hourly_crypto_data
                            (ticker,open_time,open,high,low,close,coin_volume,
                             quote_asset_volume,total_trades,market_buy_volume,
                             market_buy_quote_volume,delta,close_time) VALUES %s
                            ON CONFLICT (ticker,open_time) DO UPDATE SET
                            open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low,
                            close=EXCLUDED.close, coin_volume=EXCLUDED.coin_volume,
                            quote_asset_volume=EXCLUDED.quote_asset_volume,
                            total_trades=EXCLUDED.total_trades,
                            market_buy_volume=EXCLUDED.market_buy_volume,
                            market_buy_quote_volume=EXCLUDED.market_buy_quote_volume,
                            delta=EXCLUDED.delta, close_time=EXCLUDED.close_time""",
                            rows, page_size=1000)
                    conn.commit()
                    count += len(rows)
                    cursor = next_cursor
                if count == 0:
                    LOG.warning('%s has no candles in range', ticker)
            except Exception as exc:
                conn.rollback()
                failed.append((ticker, str(exc)))
                LOG.error('%s: %s', ticker, exc)
                if 'IP ban' in str(exc):
                    raise
            if number % 25 == 0 or number == len(tickers):
                LOG.info('Processed %s/%s symbols', number, len(tickers))
    finally:
        session.close()
    return failed


def ensure_results_db():
    conn = connect('postgres')
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute('SELECT 1 FROM pg_database WHERE datname=%s', (RESULTS,))
            if not cur.fetchone():
                cur.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(RESULTS)))
    finally:
        conn.close()


def setup_results(conn):
    with conn.cursor() as cur:
        cur.execute("""CREATE TABLE IF NOT EXISTS asset_metrics (
            period text NOT NULL, ticker text NOT NULL, start_utc timestamp NOT NULL,
            end_utc timestamp NOT NULL, candle_count integer NOT NULL,
            return_count integer NOT NULL, return_pct double precision,
            hourly_volatility_pct double precision, annual_volatility_pct double precision,
            max_drawdown_pct double precision, quote_volume double precision,
            btc_correlation double precision, btc_beta double precision,
            PRIMARY KEY (period,ticker))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS pair_metrics (
            period text NOT NULL, ticker_a text NOT NULL, ticker_b text NOT NULL,
            observations integer NOT NULL, correlation double precision,
            covariance double precision, PRIMARY KEY (period,ticker_a,ticker_b))""")
    conn.commit()


def finite(value):
    return float(value) if value is not None and math.isfinite(value) else None


def publish(source, target, periods):
    setup_results(target)
    for label, start, end in periods:
        with source.cursor() as cur:
            cur.execute("""SELECT ticker,open_time,open,close,quote_asset_volume
                FROM hourly_crypto_data WHERE open_time >= %s AND open_time < %s
                ORDER BY ticker,open_time""", (start, end))
            rows = cur.fetchall()
        if not rows:
            raise RuntimeError(f'No hourly data for {label}')
        frame = pd.DataFrame(rows, columns=['ticker','time','open','close','volume'])
        frame[['open','close','volume']] = frame[['open','close','volume']].astype(float)
        prices = frame.pivot(index='time', columns='ticker', values='close')
        prices = prices.reindex(pd.date_range(start, end, freq='h', inclusive='left'))
        returns = prices.pct_change(fill_method=None).replace([np.inf, -np.inf], np.nan)
        corr = returns.corr(min_periods=24)
        cov = returns.cov(min_periods=24)
        valid = returns.notna().astype(float)
        counts = valid.T.dot(valid)
        asset_rows = []
        for ticker, group in frame.groupby('ticker', sort=True):
            series = returns[ticker].dropna()
            vol = series.std(ddof=1) if len(series) >= 2 else np.nan
            close = group['close'].to_numpy()
            initial = float(group.iloc[0]['open'])
            equity = np.concatenate(([initial], close))
            drawdown = np.min(equity / np.maximum.accumulate(equity) - 1) * 100
            btc_corr = beta = None
            if 'BTCUSDT' in returns:
                aligned = returns[[ticker, 'BTCUSDT']].dropna() if ticker != 'BTCUSDT' else None
                if aligned is not None and len(aligned) >= 24:
                    variance = aligned['BTCUSDT'].var()
                    beta = finite(aligned[ticker].cov(aligned['BTCUSDT']) / variance) if variance else None
                elif ticker == 'BTCUSDT' and len(series) >= 24 and series.var() > 0:
                    beta = 1.0
                btc_corr = finite(corr.loc[ticker, 'BTCUSDT'])
            asset_rows.append((label, ticker, start, end, len(group), len(series),
                               finite((close[-1] / initial - 1) * 100),
                               finite(vol * 100), finite(vol * math.sqrt(8760) * 100),
                               finite(drawdown), finite(group['volume'].sum()), btc_corr, beta))
        tickers = list(prices.columns)
        pairs = []
        for i, a in enumerate(tickers):
            for b in tickers[i:]:
                n = int(counts.loc[a, b])
                pairs.append((label, a, b, n, finite(corr.loc[a,b]), finite(cov.loc[a,b])))
        with target.cursor() as cur:
            execute_values(cur, """INSERT INTO asset_metrics VALUES %s
                ON CONFLICT (period,ticker) DO UPDATE SET
                start_utc=EXCLUDED.start_utc,end_utc=EXCLUDED.end_utc,
                candle_count=EXCLUDED.candle_count,return_count=EXCLUDED.return_count,
                return_pct=EXCLUDED.return_pct,hourly_volatility_pct=EXCLUDED.hourly_volatility_pct,
                annual_volatility_pct=EXCLUDED.annual_volatility_pct,
                max_drawdown_pct=EXCLUDED.max_drawdown_pct,quote_volume=EXCLUDED.quote_volume,
                btc_correlation=EXCLUDED.btc_correlation,btc_beta=EXCLUDED.btc_beta""",
                asset_rows, page_size=1000)
            execute_values(cur, """INSERT INTO pair_metrics VALUES %s
                ON CONFLICT (period,ticker_a,ticker_b) DO UPDATE SET
                observations=EXCLUDED.observations,correlation=EXCLUDED.correlation,
                covariance=EXCLUDED.covariance""", pairs, page_size=2000)
        target.commit()
        LOG.info('Published %s: %s assets, %s pairs', label, len(asset_rows), len(pairs))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--year', type=int, default=2026)
    parser.add_argument('--metrics-only', action='store_true')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    year = args.year
    dates = [datetime(year, month, 1) for month in (1, 2, 3, 4)]
    periods = [(f'{year}-{i+1:02}', dates[i], dates[i+1]) for i in range(3)]
    periods.append((f'{year}-Q1', dates[0], dates[3]))
    source = connect(SOURCE)
    try:
        if not args.metrics_only:
            setup_source(source)
            with source.cursor() as cur:
                cur.execute('SELECT DISTINCT ticker FROM global_crypto_data ORDER BY ticker')
                tickers = [r[0] for r in cur.fetchall() if r[0]]
            failed = fetch_all(source, tickers, stamp(dates[0]), stamp(dates[3]))
            if failed:
                LOG.warning('Incomplete symbols: %s', failed)
                (Path(__file__).resolve().parent / f'backfill_failures_{year}.txt').write_text(
                    '\n'.join(f'{ticker}: {reason}' for ticker, reason in failed), encoding='utf-8')
        ensure_results_db()
        target = connect(RESULTS)
        try:
            publish(source, target, periods)
        finally:
            target.close()
    finally:
        source.close()


if __name__ == '__main__':
    main()
