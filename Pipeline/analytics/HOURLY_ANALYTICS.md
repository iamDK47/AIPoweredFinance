# Hourly crypto analytics

The results database `Crypto_Analytics_Results` contains October, November,
December and Q4 2026 metrics. December and Q4 end at 2026-12-23 19:00 UTC
(exclusive). The raw `Crypto_Analytics` candle database is maintained separately.

## Results

`asset_metrics` stores return, hourly and annualized volatility, maximum
drawdown, quote volume, BTC correlation and BTC beta. `pair_metrics` stores
one triangle of the correlation and covariance matrix, including the diagonal.
Returns use adjacent hourly closes. Missing hours are not forward-filled.
Pair statistics require at least 24 aligned returns. Annualization uses
8,760 hours. Undefined statistics are stored as NULL.

## Export and import

The local compressed export is `crypto_results_latest_2026.sql.gz`.
Decompress and import it into an empty Neon database from the project root.

```powershell
python -c "import gzip,shutil; a=gzip.open('Pipeline/analytics/crypto_results_latest_2026.sql.gz','rb'); b=open('Pipeline/analytics/crypto_results_latest_2026.sql','wb'); shutil.copyfileobj(a,b); b.close(); a.close()"
psql "$env:NEON_DATABASE_URL" -v ON_ERROR_STOP=1 -f Pipeline/analytics/crypto_results_latest_2026.sql
```

For an existing Neon database, set `NEON_DATABASE_URL` or `DATABASE_URL` in the local `.env`
and run the sync below. It updates matching rows and removes the old Q1 2026
results when the flag is supplied.

```powershell
& .\Pipeline\venv\Scripts\python.exe .\Pipeline\analytics\sync_results_to_neon.py --remove-q1-2026
```

Keep database connection strings private.

## Recalculate

```powershell
& .\Pipeline\venv\Scripts\python.exe .\Pipeline\analytics\publish_recent.py
& .\Pipeline\venv\Scripts\python.exe .\Pipeline\analytics\export_results.py
```
