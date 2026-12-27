from database.postgres_conn import postgres_conn

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import json
import dtale

def db_data():
    conn = postgres_conn()
    try:
        query = """SELECT close_time, close, quote_asset_volume, open_time, ticker
                   FROM global_crypto_data
                   WHERE open_time BETWEEN '2026-06-01 00:00:00.000'
                                       AND '2026-06-30 23:59:59.999'"""

        data = pd.read_sql(query, conn)
    finally:
        conn.close()

    data_pivot = data.pivot(index='open_time', columns='ticker', values='close')
    returns = data_pivot.pct_change() * 100

    # Rolling correlation against BTC and pairwise correlation across tickers.
    rolling_corr = returns.rolling(29).corr(returns['BTCUSDT'])
    correlation_matrix = returns.corr()

    print(correlation_matrix)
    if 'ETHUSDT' in correlation_matrix.index and 'BTCUSDT' in correlation_matrix.columns:
        print(correlation_matrix.loc['ETHUSDT', 'BTCUSDT'])
    if 'ETHUSDT' in rolling_corr.columns:
        print(rolling_corr['ETHUSDT'])

    return rolling_corr, correlation_matrix


if __name__ == '__main__':
    db_data()
