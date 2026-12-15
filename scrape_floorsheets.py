#!/usr/bin/env python3
"""Fetch NEPSE floorsheets into one Parquet file per trading date.

Run without date arguments to catch up from the latest archived file through
today in Nepal time. Use --date for one date, or --start/--end for an
inclusive historical range.
"""

import argparse
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests


BASE_URL = "https://sharehubnepal.com/live/api/v2/floorsheet"
PAGE_SIZE = 100
DEFAULT_WORKERS = 10
MAX_RETRIES = 3
RETRY_BACKOFF_SEC = 1.5
MAX_ATTEMPTS_DAILY = 4
MAX_ATTEMPTS_RANGE = 3
RETRY_DELAY_SEC = 5
NEPAL_TZ = timezone(timedelta(hours=5, minutes=45))
ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"
FAILURES_LOG = ROOT_DIR / "backfill_failures.txt"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (research scraper; contact: you@example.com)",
    "Accept": "application/json",
}


class OutOfRangeDateError(Exception):
    """Raised when the API returns data for a different date than requested."""


def format_date(value: date) -> str:
    """Format a date as the unpadded YYYY-M-D string expected by the API."""
    return f"{value.year}-{value.month}-{value.day}"


def to_iso(value: str) -> str:
    """Convert an unpadded API date to YYYY-MM-DD."""
    year, month, day = value.split("-")
    return f"{int(year):04d}-{int(month):02d}-{int(day):02d}"


def _get_page(session: requests.Session, date_str: str, page: int) -> dict:
    response = session.get(
        BASE_URL,
        params={"Size": PAGE_SIZE, "date": date_str, "page": page},
        headers=HEADERS,
        timeout=30,
    )
    response.raise_for_status()
    payload = response.json()
    if not payload.get("success", True):
        raise RuntimeError(f"API returned success=false: {payload.get('message')}")
    return payload["data"]


def _get_page_with_retry(
    session: requests.Session, date_str: str, page: int
) -> dict:
    last_error = None
    for attempt in range(MAX_RETRIES):
        try:
            return _get_page(session, date_str, page)
        except Exception as error:
            last_error = error
            time.sleep(RETRY_BACKOFF_SEC * (attempt + 1))
    raise last_error


def fetch_full_day(
    target_date: date, workers: int = DEFAULT_WORKERS, verbose: bool = False
) -> dict:
    """Fetch and paginate all floorsheet rows for one date."""
    date_str = format_date(target_date)
    requested_iso = target_date.isoformat()
    started = time.time()

    with requests.Session() as session:
        first = _get_page_with_retry(session, date_str, 1)
        total_items = first["totalItems"]
        total_pages = first["totalPages"]
        meta = {
            key: first[key]
            for key in ("totalAmount", "totalQty", "totalTrades", "totalItems")
        }

        if total_items == 0:
            if verbose:
                print(f"[{requested_iso}] no trades", flush=True)
            return {
                "date": date_str,
                "records": [],
                "meta": meta,
                "elapsed": time.time() - started,
            }

        seen_date = first["content"][0]["businessDate"][:10]
        if seen_date != requested_iso:
            raise OutOfRangeDateError(
                f"Requested {requested_iso} but API returned businessDate="
                f"{seen_date} — date is outside the available range, or the "
                "API substituted a fallback date."
            )

        records = list(first["content"])
        if verbose:
            print(
                f"[{requested_iso}] starting: {total_items:,} records, "
                f"{total_pages:,} pages, {workers} workers",
                flush=True,
            )

        if total_pages > 1:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures = {
                    executor.submit(
                        _get_page_with_retry, session, date_str, page
                    ): page
                    for page in range(2, total_pages + 1)
                }
                done = 1
                last_reported = 1
                for future in as_completed(futures):
                    page_data = future.result()
                    records.extend(page_data["content"])
                    done += 1
                    if verbose and (
                        done - last_reported >= 50 or done == total_pages
                    ):
                        elapsed = time.time() - started
                        percent = done / total_pages * 100
                        print(
                            f"[{requested_iso}] pages {done:,}/{total_pages:,} "
                            f"({percent:5.1f}%) records {len(records):,} "
                            f"elapsed {elapsed:.1f}s",
                            flush=True,
                        )
                        last_reported = done

    elapsed = time.time() - started
    if verbose:
        print(
            f"[{requested_iso}] download complete: "
            f"{len(records):,} records in {elapsed:.1f}s",
            flush=True,
        )
    return {"date": date_str, "records": records, "meta": meta, "elapsed": elapsed}


def check_completeness(result: dict) -> tuple[bool, list[str]]:
    """Check fetched rows against API totals and the requested date."""
    problems = []
    records, meta = result["records"], result["meta"]

    if len(records) != meta["totalItems"]:
        problems.append(
            f"row count mismatch: got {len(records)}, API says {meta['totalItems']}"
        )

    if meta["totalItems"] > 0 and records:
        summed_qty = sum(record["contractQuantity"] for record in records)
        summed_amount = sum(record["contractAmount"] for record in records)
        if abs(summed_qty - meta["totalQty"]) > 1:
            problems.append(
                f"quantity sum mismatch: {summed_qty} vs {meta['totalQty']}"
            )
        if abs(summed_amount - meta["totalAmount"]) > 1:
            problems.append(
                f"amount sum mismatch: {summed_amount} vs {meta['totalAmount']}"
            )

        contract_ids = [record["contractId"] for record in records]
        if len(contract_ids) != len(set(contract_ids)):
            problems.append("duplicate contractIds found")

        requested_iso = to_iso(result["date"])
        wrong_dates = {
            record["businessDate"][:10] for record in records
        } - {requested_iso}
        if wrong_dates:
            problems.append(f"records with unexpected businessDate: {wrong_dates}")

    return not problems, problems


def is_nepse_trading_day(value: date) -> bool:
    """NEPSE trades Sunday through Thursday."""
    return value.weekday() not in (4, 5)


def daterange(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def records_to_parquet(records: list, out_path: Path):
    import pandas as pd

    frame = pd.DataFrame(records)
    if not frame.empty:
        for column in ("symbol", "name", "buyerBrokerName", "sellerBrokerName"):
            if column in frame.columns:
                frame[column] = frame[column].astype("category")
        for column in ("businessDate", "tradeTime"):
            if column in frame.columns:
                frame[column] = pd.to_datetime(
                    frame[column], format="mixed", utc=True
                )
    frame.to_parquet(out_path, compression="zstd", index=False)
    return frame


def latest_data_date() -> date | None:
    """Return the latest valid data/<year>/<YYYY-MM-DD>.parquet date."""
    latest = None
    for path in DATA_DIR.glob("*/*.parquet"):
        try:
            file_date = date.fromisoformat(path.stem)
        except ValueError:
            continue
        if path.parent.name != str(file_date.year):
            continue
        if latest is None or file_date > latest:
            latest = file_date
    return latest


def write_result(result: dict, target_date: date) -> None:
    records = result["records"]
    if not records:
        print(f"No records for {target_date}; skipping write.")
        return

    output_dir = DATA_DIR / str(target_date.year)
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"{target_date.isoformat()}.parquet"
    frame = records_to_parquet(records, output_path)
    size_kb = output_path.stat().st_size / 1024
    print(f"Wrote {output_path} ({len(frame)} rows, {size_kb:.1f} KB)")


def run_range(
    start: date,
    end: date,
    workers: int,
    skip_existing: bool,
    historical: bool,
) -> int:
    dates = list(daterange(start, end))
    max_attempts = MAX_ATTEMPTS_RANGE if historical else MAX_ATTEMPTS_DAILY
    successes = skipped = out_of_range = failures_count = 0
    failures = []
    started = time.time()

    print("=" * 70)
    print("NEPSE FLOORSHEET SCRAPE")
    print(f"Date range      : {start} through {end} (inclusive)")
    print(f"Calendar dates  : {len(dates)}")
    print(f"Workers/day     : {workers}")
    print(f"Skip existing   : {skip_existing}")
    print("=" * 70, flush=True)

    for index, target in enumerate(dates, 1):
        iso = target.isoformat()
        print(f"\nDATE {index}/{len(dates)}: {iso}", flush=True)

        if not is_nepse_trading_day(target):
            print(f"[{iso}] skipped by weekly calendar", flush=True)
            continue

        output_path = DATA_DIR / str(target.year) / f"{iso}.parquet"
        if skip_existing and output_path.exists():
            skipped += 1
            print(f"[{iso}] already exists — skipped", flush=True)
            continue

        succeeded = False
        for attempt in range(1, max_attempts + 1):
            try:
                print(
                    f"[{iso}] downloading (attempt {attempt}/{max_attempts})",
                    flush=True,
                )
                result = fetch_full_day(
                    target, workers=workers, verbose=historical
                )
            except OutOfRangeDateError as error:
                print(f"[{iso}] OUT OF RANGE: {error}", flush=True)
                out_of_range += 1
                succeeded = True
                break
            except Exception as error:
                print(f"[{iso}] request error (attempt {attempt}): {error}", flush=True)
                if attempt < max_attempts:
                    time.sleep(RETRY_DELAY_SEC)
                continue

            if not result["records"]:
                print(f"[{iso}] no trades (holiday or non-trading day)", flush=True)
                succeeded = True
                break

            complete, problems = check_completeness(result)
            if not complete:
                print(f"[{iso}] incomplete (attempt {attempt}): {problems}", flush=True)
                if attempt < max_attempts:
                    time.sleep(RETRY_DELAY_SEC)
                continue

            try:
                write_result(result, target)
            except Exception as error:
                print(f"[{iso}] parquet conversion error: {error}", flush=True)
                if attempt < max_attempts:
                    time.sleep(RETRY_DELAY_SEC)
                continue

            successes += 1
            succeeded = True
            print(
                f"[{iso}] COMPLETE — {len(result['records']):,} rows "
                f"in {result['elapsed']:.1f}s",
                flush=True,
            )
            break

        if not succeeded:
            failures_count += 1
            failures.append(iso)
            print(f"[{iso}] FAILED", flush=True)

    print("\n" + "=" * 70)
    print("SCRAPE SUMMARY")
    print(f"Successful       : {successes:,}")
    print(f"Skipped existing : {skipped:,}")
    print(f"Out of range     : {out_of_range:,}")
    print(f"Failed           : {failures_count:,}")
    print(f"Elapsed          : {time.time() - started:.1f}s")
    print("=" * 70, flush=True)

    if historical:
        if failures:
            FAILURES_LOG.write_text("\n".join(failures) + "\n", encoding="utf-8")
        elif FAILURES_LOG.exists():
            FAILURES_LOG.unlink()

    return 1 if failures_count else 0


def parse_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}; expected YYYY-MM-DD"
        ) from error


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=parse_date, help="Scrape one YYYY-MM-DD date")
    parser.add_argument("--start", type=parse_date, help="Historical range start")
    parser.add_argument("--end", type=parse_date, help="Historical range end")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument(
        "--skip-existing",
        action="store_true",
        help="Skip dates that already have a Parquet file",
    )
    args = parser.parse_args(argv)

    if args.workers < 1:
        parser.error("--workers must be at least 1")
    if args.date and (args.start or args.end):
        parser.error("--date cannot be combined with --start or --end")
    if bool(args.start) != bool(args.end):
        parser.error("--start and --end must be provided together")
    if args.start and args.end and args.start > args.end:
        parser.error("--start must be on or before --end")

    historical = args.start is not None
    if historical:
        start, end = args.start, args.end
    elif args.date:
        start = end = args.date
    else:
        end = datetime.now(NEPAL_TZ).date()
        latest = latest_data_date()
        start = latest + timedelta(days=1) if latest else end
        print(
            f"Automatic mode: latest archived date is {latest or 'none'}; "
            f"checking {start} through {end}.",
            flush=True,
        )

    if start > end:
        print(f"Archive is current through {end}; nothing to scrape.")
        return 0

    return run_range(
        start=start,
        end=end,
        workers=args.workers,
        skip_existing=args.skip_existing,
        historical=historical,
    )


if __name__ == "__main__":
    raise SystemExit(main())
