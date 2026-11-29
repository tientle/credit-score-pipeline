"""Ingest FRED unemployment series into the raw Parquet layer.

Flow:
    FRED public CSV endpoint (one request per series, retried on failure)
    -> data/landing/fred/<SERIES>.csv          (exact response body)
    -> data/raw/fred/unemployment.parquet      (series_id, observation_date, value)
    -> data/raw/fred/unemployment.manifest.json

Values are stored exactly as FRED sends them (strings). FRED uses "." for a
missing observation; the cleaning step converts it to null.

The run is all-or-nothing: if any series fails, nothing is written to raw/,
so downstream tasks never see a partial dataset.

Usage:
    python -m src.ingestion.fred --series UNRATE --start 2005-01-01
"""

from __future__ import annotations

import argparse
import csv
import io
import time
from datetime import date, datetime
from pathlib import Path
from typing import Callable
from urllib.parse import urlencode

import polars as pl
import requests

from src.ingestion import config
from src.ingestion.utils import (
    PIPELINE_VERSION,
    IngestionError,
    append_run_log,
    get_logger,
    git_commit,
    new_run_id,
    schema_as_dict,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    write_bytes_atomic,
    write_json_atomic,
    write_parquet_atomic,
)

SOURCE_NAME = "fred"
# FRED renamed the date column from DATE to observation_date in 2024.
DATE_HEADERS = {"date", "observation_date"}
RAW_COLUMNS = ["series_id", "observation_date", "value"]
# FRED marks a missing observation with "." and sometimes leaves it empty
# (e.g. UNRATE 2025-10: no survey data due to the 2025 government shutdown).
MISSING_MARKERS = {".", ""}
logger = get_logger("ingestion.fred")

Fetcher = Callable[[str], str]


# ---- Fetch ---------------------------------------------------------------
def build_url(
    series_id: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> str:
    params = {"id": series_id}
    if start_date:
        params["cosd"] = start_date
    if end_date:
        params["coed"] = end_date
    return f"{config.FRED_GRAPH_URL}?{urlencode(params)}"


def fetch_csv(
    url: str,
    *,
    session: requests.Session | None = None,
    retries: int = config.FRED_MAX_RETRIES,
    backoff: float = config.FRED_BACKOFF_SECONDS,
    timeout: float = config.FRED_TIMEOUT_SECONDS,
) -> str:
    """GET `url` with retries and exponential backoff.

    Network errors, timeouts, 429 and 5xx are retried. Other 4xx errors
    mean the request itself is wrong (e.g. unknown series), so they fail
    immediately.
    """
    http = session or requests.Session()
    last_error = "unknown error"

    for attempt in range(1, retries + 1):
        try:
            resp = http.get(url, timeout=timeout)
            status = resp.status_code
            if status == 200 and resp.text.strip():
                return resp.text
            if 400 <= status < 500 and status != 429:
                raise IngestionError(
                    f"FRED returned HTTP {status} for {url}"
                )
            if status == 200:
                last_error = "empty response"
            else:
                last_error = f"HTTP {status}"
        except requests.RequestException as exc:
            last_error = f"{type(exc).__name__}: {exc}"

        if attempt < retries:
            wait = backoff * (2 ** (attempt - 1))
            logger.warning(
                "FRED request failed (%s), attempt %d/%d; retrying in %.1fs",
                last_error, attempt, retries, wait,
            )
            time.sleep(wait)

    raise IngestionError(
        f"FRED request failed after {retries} attempts ({last_error}): {url}"
    )


# ---- Parse ---------------------------------------------------------------
def _check_date(obs_date: str, series_id: str, line_no: int) -> None:
    try:
        datetime.strptime(obs_date, "%Y-%m-%d")
    except ValueError:
        raise IngestionError(
            f"{series_id} line {line_no}: invalid date {obs_date!r}"
        ) from None


def _check_value(value: str, series_id: str, line_no: int) -> None:
    if value in MISSING_MARKERS:
        return
    try:
        float(value)
    except ValueError:
        raise IngestionError(
            f"{series_id} line {line_no}: non-numeric value {value!r}"
        ) from None


def parse_fred_csv(text: str, series_id: str) -> list[dict[str, str]]:
    """Validate a FRED CSV response and return rows in long format.

    Catches the common silent failures: an HTML error page instead of CSV,
    the wrong series, malformed dates or non-numeric values.
    """
    reader = csv.reader(io.StringIO(text.lstrip("\ufeff")))
    try:
        header = next(reader)
    except StopIteration:
        raise IngestionError(
            f"FRED response for {series_id} is empty"
        ) from None

    if len(header) != 2 or header[0].strip().lower() not in DATE_HEADERS:
        raise IngestionError(
            f"Unexpected FRED header for {series_id}: {header[:3]} "
            "(is this an error page?)"
        )
    if header[1].strip().upper() != series_id.upper():
        raise IngestionError(
            f"Expected series {series_id} but response contains {header[1]!r}"
        )

    rows: list[dict[str, str]] = []
    for line_no, record in enumerate(reader, start=2):
        if not record or all(not cell.strip() for cell in record):
            continue
        if len(record) != 2:
            raise IngestionError(
                f"{series_id} line {line_no}: expected 2 fields, got {record}"
            )
        obs_date = record[0].strip()
        value = record[1].strip()
        _check_date(obs_date, series_id, line_no)
        _check_value(value, series_id, line_no)
        rows.append({
            "series_id": series_id.upper(),
            "observation_date": obs_date,
            "value": value,
        })

    if not rows:
        raise IngestionError(f"FRED returned no observations for {series_id}")
    return rows


# ---- Helpers for ingest_fred ----------------------------------------------
def _validate_iso_date(label: str, value: str | None) -> None:
    if not value:
        return
    try:
        date.fromisoformat(value)
    except ValueError:
        raise IngestionError(
            f"{label} must be YYYY-MM-DD, got {value!r}"
        ) from None


def _series_summary(series_id: str, url: str, text: str, rows: list) -> dict:
    return {
        "series_id": series_id,
        "source_url": url,
        "row_count": len(rows),
        "first_date": rows[0]["observation_date"],
        "last_date": rows[-1]["observation_date"],
        "missing_values": sum(r["value"] in MISSING_MARKERS for r in rows),
        "missing_dates": [
            r["observation_date"] for r in rows if r["value"] in MISSING_MARKERS
        ],
        "response_sha256": sha256_bytes(text.encode("utf-8")),
    }


# ---- Public entry point ----------------------------------------------------
def ingest_fred(
    series_ids: list[str] | None = None,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    landing_dir: Path | None = None,
    raw_dir: Path | None = None,
    metadata_dir: Path | None = None,
    fetcher: Fetcher | None = None,
) -> dict:
    """Download, validate and store FRED series. Returns the manifest."""
    series_ids = [s.upper() for s in (series_ids or config.FRED_SERIES)]
    start_date = start_date or config.FRED_START_DATE
    end_date = end_date or config.FRED_END_DATE
    landing_dir = Path(landing_dir or config.LANDING_DIR / SOURCE_NAME)
    raw_dir = Path(raw_dir or config.RAW_DIR / SOURCE_NAME)
    metadata_dir = Path(metadata_dir or config.METADATA_DIR)
    fetch = fetcher or fetch_csv

    output_path = raw_dir / config.FRED_OUTPUT_NAME
    manifest_path = raw_dir / "unemployment.manifest.json"
    run_id = new_run_id()
    started = utc_now_iso()
    logger.info(
        "[%s] FRED ingestion started (series=%s, %s..%s)",
        run_id, series_ids, start_date, end_date or "latest",
    )

    try:
        _validate_iso_date("start_date", start_date)
        _validate_iso_date("end_date", end_date)

        # 1) Fetch + validate everything in memory first (all-or-nothing).
        responses: dict[str, str] = {}
        all_rows: list[dict[str, str]] = []
        per_series: list[dict] = []
        for series_id in series_ids:
            url = build_url(series_id, start_date, end_date)
            text = fetch(url)
            rows = parse_fred_csv(text, series_id)
            responses[series_id] = text
            all_rows.extend(rows)
            per_series.append(_series_summary(series_id, url, text, rows))
            logger.info(
                "[%s] %s: %d observations (%s..%s)",
                run_id, series_id, len(rows),
                rows[0]["observation_date"], rows[-1]["observation_date"],
            )

        # 2) Only now touch the filesystem.
        for series_id, text in responses.items():
            landing_file = landing_dir / f"{series_id}.csv"
            write_bytes_atomic(text.encode("utf-8"), landing_file)

        schema = {col: pl.String for col in RAW_COLUMNS}
        df = pl.DataFrame(all_rows, schema=schema)
        write_parquet_atomic(df, output_path)

        # 3) Metadata.
        manifest = {
            "run_id": run_id,
            "status": "success",
            "source": SOURCE_NAME,
            "description": (
                "FRED monthly unemployment series "
                "(raw, long format, values as strings)"
            ),
            "source_url": config.FRED_GRAPH_URL,
            "series": per_series,
            "parameters": {
                "series_ids": series_ids,
                "start_date": start_date,
                "end_date": end_date,
            },
            "retrieved_at": started,
            "finished_at": utc_now_iso(),
            "output_path": str(output_path),
            "output_sha256": sha256_file(output_path),
            "row_count": df.height,
            "column_count": df.width,
            "columns": df.columns,
            "schema": schema_as_dict(df),
            "pipeline_version": PIPELINE_VERSION,
            "git_commit": git_commit(),
        }
        write_json_atomic(manifest, manifest_path)
        append_run_log(
            {
                "run_id": run_id,
                "source": SOURCE_NAME,
                "status": "success",
                "row_count": df.height,
                "series_ids": series_ids,
                "output_path": str(output_path),
                "started_at": started,
                "finished_at": manifest["finished_at"],
            },
            metadata_dir,
        )
        logger.info("[%s] Wrote %d rows -> %s", run_id, df.height, output_path)
        return manifest

    except Exception as exc:
        logger.error("[%s] FRED ingestion failed: %s", run_id, exc)
        append_run_log(
            {
                "run_id": run_id,
                "source": SOURCE_NAME,
                "status": "failed",
                "error": str(exc),
                "started_at": started,
                "finished_at": utc_now_iso(),
            },
            metadata_dir,
        )
        if isinstance(exc, IngestionError):
            raise
        raise IngestionError(
            f"Unexpected error during FRED ingestion: {exc}"
        ) from exc


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest FRED unemployment data into data/raw/"
    )
    parser.add_argument(
        "--series", nargs="+",
        help="FRED series IDs (default: FRED_SERIES, e.g. UNRATE)",
    )
    parser.add_argument("--start", help="Start date YYYY-MM-DD")
    parser.add_argument("--end", help="End date YYYY-MM-DD")
    args = parser.parse_args(argv)
    ingest_fred(args.series, start_date=args.start, end_date=args.end)


if __name__ == "__main__":
    main()