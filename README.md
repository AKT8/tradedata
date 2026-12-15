# NEPSE Floorsheet Archive

This repository collects NEPSE floorsheet records: **individual executed
trades**, not daily price summaries. Each trading date is stored as one
Parquet file at `data/<year>/<YYYY-MM-DD>.parquet`.

## The two update paths

```text
Daily workflow (automatic, Sunday-Thursday after market close)
  -> scripts/scrape_daily.py
  -> fetch and validate that day's trades
  -> write/replace data/<year>/<date>.parquet
  -> commit the file to the repository

Historical workflow (manual, for gaps, corrections, or initial loading)
  -> scripts/scrape_historical.py
  -> walk an inclusive start/end date range
  -> fetch and validate each trading day
  -> commit successful files and a failure log
```

Both scripts use `scraper/floorsheet_lib.py` for API pagination, retrying,
date checks, completeness checks, and Parquet conversion. The API returns at
most 100 records per page, so the library fetches all pages for each date.
The API expects unpadded dates internally and may substitute a different
date outside its supported range; the library checks `businessDate` before
accepting any rows.

## What each file does

| File | Purpose |
| --- | --- |
| `.github/workflows/daily-scrape.yml` | Runs the daily job on a schedule; also supports a manual one-date run. |
| `.github/workflows/historical-scrape.yml` | Manual date-range backfill, with controls for overwriting and request concurrency. |
| `scripts/scrape_daily.py` | Fetches one date (today in Nepal time by default), retries incomplete results, and writes one Parquet file. |
| `scripts/scrape_historical.py` | Fetches a range one date at a time; retries failures and can skip files that already exist. |
| `scraper/floorsheet_lib.py` | Shared API client, pagination, validation, trading-calendar, and Parquet helpers. |
| `data/<year>/<date>.parquet` | The archived trade rows, partitioned by year and date. |
| `requirements.txt` | Python packages needed by the scrapers. |

## Daily: keep the archive current

The **Daily Floorsheet Scrape** workflow runs at 15:45 Nepal time (UTC
10:00), Sunday through Thursday, after the market closes. It fetches that
date, checks that the records match the API totals, then commits the Parquet
file. Friday and Saturday are not trading days. If the API data is not ready
or validation fails, the script retries and the workflow fails without
committing an incomplete result.

To rerun one date, open **Actions → Daily Floorsheet Scrape → Run workflow**
and enter the date as `YYYY-MM-DD`. Leaving the date empty uses today's date
in Nepal time.

## Historical: fill gaps or refresh old data

Use **Actions → Historical Floorsheet Backfill → Run workflow** and provide
an inclusive `start_date` and `end_date`. Run bounded ranges (for example,
one year at a time) to keep execution time and commit size manageable.

- `skip_existing: true` (default) skips any date that already has a Parquet
  file. This is best for resuming an interrupted backfill.
- Set `skip_existing: false` to fetch the entire range again and replace
  existing files. Use this to repair or refresh dates that are already in the
  archive.
- `workers` controls concurrent page requests for each date; the default is
  10.

Successful dates and `backfill_failures.txt` are committed even if some dates
fail. The workflow then reports failure so the run is visible in Actions.
Rerun the same range with `skip_existing: true` to retry only dates that
weren't saved. The failure log is replaced on each run and removed when all
dates succeed. Dates with no trades or outside the API's available range do
not produce Parquet files.

For local runs, install `requirements.txt` and use the same scripts:

```bash
python -m pip install -r requirements.txt
python scripts/scrape_daily.py --date 2026-08-27
python scripts/scrape_historical.py --start 2024-01-01 --end 2024-12-31 --skip-existing
```

The API can silently substitute another date when a requested date is outside
its available range. The scraper checks the returned `businessDate` and
refuses to save mismatched data.

## Querying the archive

```python
import duckdb

con = duckdb.connect()
trades = con.execute("""
    SELECT * FROM read_parquet('data/*/*.parquet')
    WHERE symbol = 'NABIL' AND businessDate = '2026-08-27'
""").df()
```
