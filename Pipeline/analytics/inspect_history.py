"""Report stored candle coverage by UTC month and ticker without modifying data."""
import csv
from collections import Counter
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
import os

ROOT = Path(__file__).resolve().parents[2]
load_dotenv(ROOT / '.env')


def main():
    with psycopg2.connect(host='localhost', port=5432, dbname='Crypto_Analytics',
                          user='postgres', password=os.getenv('DB_Password')) as conn:
        with conn.cursor() as cur:
            cur.execute("""SELECT ticker, date_trunc('month', open_time)::date,
                           count(*), min(open_time), max(open_time)
                           FROM global_crypto_data GROUP BY 1, 2 ORDER BY 2, 1""")
            rows = cur.fetchall()
    path = Path(__file__).resolve().parent / 'coverage.csv'
    with path.open('w', newline='', encoding='utf-8') as out:
        writer = csv.writer(out)
        writer.writerow(['ticker', 'month', 'rows', 'first_open', 'last_open'])
        writer.writerows(rows)
    print('Unique tickers:', len({r[0] for r in rows}))
    for month, count in sorted(Counter(r[1] for r in rows).items()):
        print(month, 'tickers', count, 'rows', sum(r[2] for r in rows if r[1] == month))
    print('Coverage report:', path)


if __name__ == '__main__':
    main()
