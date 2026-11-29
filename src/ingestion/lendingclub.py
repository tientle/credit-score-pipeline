"""Ingest LendingClub loan data into the raw Parquet layer.

Flow:
    source (http(s) URL or local CSV / .csv.gz / .zip)
    -> data/landing/lendingclub/                (original file, untouched)
    -> data/raw/lendingclub/loans.parquet        (all columns, as strings)
    -> data/raw/lendingclub/loans.manifest.json  (lineage + quality facts)

The full dataset is large (~1.7 GB CSV, ~2.26M rows, 151 columns), so the
CSV is streamed to Parquet with Polars' lazy API instead of being loaded
into memory at once.

Columns are read as strings on purpose: the raw layer is a faithful copy
of the source, so values like "13.5%" or " 36 months" are not silently
changed or turned into nulls by type inference. Casting belongs to the
cleaning step.

Usage:
    python -m src.ingestion.lendingclub            # default source from config
    python -m src.ingestion.lendingclub --source data/landing/lendingclub/loans.csv
    python -m src.ingestion.lendingclub --force    # re-download and rebuild
"""

from __future__ import annotations

import argparse
import gzip
import os
import shutil
import tempfile
import zipfile
from pathlib import Path
from urllib.parse import urlparse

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
    read_manifest,
    sha256_file,
    utc_now_iso,
    validate_columns,
    write_json_atomic,
)

SOURCE_NAME = "lendingclub"
MANIFEST_NAME = "loans.manifest.json"
SUPPORTED_SUFFIXES = {".csv", ".txt", ".gz", ".zip"}
DOWNLOAD_CHUNK = 1 << 20  # 1 MB
DOWNLOAD_LOG_EVERY = 200 * DOWNLOAD_CHUNK  # log progress every 200 MB
logger = get_logger("ingestion.lendingclub")


# ---- Step 1: locate the source file ----------------------------------------
def _download(url: str, dest: Path) -> None:
    tmp = dest.with_name(dest.name + ".tmp")
    dest.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Downloading %s -> %s", url, dest)
    try:
        with requests.get(url, stream=True, timeout=60) as resp:
            resp.raise_for_status()
            written = 0
            with open(tmp, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=DOWNLOAD_CHUNK):
                    fh.write(chunk)
                    written += len(chunk)
                    if written % DOWNLOAD_LOG_EVERY < len(chunk):
                        logger.info("  downloaded %d MB", written >> 20)
        tmp.replace(dest)
        logger.info("Download finished (%d MB)", written >> 20)
    except requests.RequestException as exc:
        raise IngestionError(
            f"Could not download LendingClub data from {url}: {exc}"
        ) from exc
    finally:
        if tmp.exists():
            tmp.unlink()


def resolve_source(source: str, landing_dir: Path, force: bool = False) -> Path:
    """Return a local path for `source`.

    For a URL, the file is downloaded into the landing folder once and
    reused on later runs (use force=True to download it again).
    """
    if source.startswith(("http://", "https://")):
        name = Path(urlparse(source).path).name or "lendingclub_download.csv"
        dest = landing_dir / name
        if dest.is_file() and not force:
            logger.info("Using previously downloaded file %s", dest)
        else:
            _download(source, dest)
        path = dest
    else:
        path = Path(source).expanduser()
        if not path.is_file():
            raise IngestionError(
                f"LendingClub source file not found: {path}. "
                "Put the dataset in data/landing/lendingclub/ "
                "(see docs/data_sources.md) or set LENDINGCLUB_SOURCE."
            )

    if path.suffix.lower() not in SUPPORTED_SUFFIXES:
        raise IngestionError(
            f"Unsupported LendingClub file type '{path.suffix}' ({path.name})"
        )
    return path


# ---- Step 2: get a plain CSV out of it --------------------------------------
def _extract_single_csv(zip_path: Path, workdir: Path) -> Path:
    with zipfile.ZipFile(zip_path) as zf:
        csvs = [
            n for n in zf.namelist()
            if n.lower().endswith(".csv") and not n.startswith("__MACOSX")
        ]
        if len(csvs) != 1:
            raise IngestionError(
                f"Expected exactly one CSV inside {zip_path.name}, found {csvs}"
            )
        target = workdir / Path(csvs[0]).name
        with zf.open(csvs[0]) as src, open(target, "wb") as dst:
            shutil.copyfileobj(src, dst)
    return target


def materialize_csv(path: Path, workdir: Path) -> Path:
    """Decompress .gz / .zip into `workdir`; plain CSVs are returned as is."""
    suffix = path.suffix.lower()
    if suffix == ".gz":
        out = workdir / path.with_suffix("").name
        with gzip.open(path, "rb") as src, open(out, "wb") as dst:
            shutil.copyfileobj(src, dst)
        return out
    if suffix == ".zip":
        return _extract_single_csv(path, workdir)
    return path


# ---- Step 3: scan, write and profile ----------------------------------------
def scan_raw_csv(csv_path: Path) -> tuple[pl.LazyFrame, list[str]]:
    """Lazily scan the CSV with every column as String.

    Nothing is loaded into memory yet; only the header is read here.
    """
    try:
        lf = pl.scan_csv(
            csv_path,
            infer_schema_length=0,  # 0 = do not guess types: all String
            encoding="utf8-lossy",
        )
        columns = lf.collect_schema().names()
    except Exception as exc:  # polars raises several error types
        raise IngestionError(
            f"Could not parse {csv_path.name} as CSV: {exc}"
        ) from exc

    # A UTF-8 byte-order mark would otherwise stick to the first column name.
    if columns and columns[0].startswith("\ufeff"):
        clean = columns[0].lstrip("\ufeff")
        lf = lf.rename({columns[0]: clean})
        columns = [clean, *columns[1:]]
    return lf, columns


def profile_parquet(path: Path) -> dict:
    """Row count, schema, null counts and empty rows, read from Parquet."""
    scan = pl.scan_parquet(path)
    schema = scan.collect_schema()
    row_count = scan.select(pl.len()).collect().item()
    null_counts = scan.null_count().collect().row(0, named=True)
    empty_rows = (
        scan.filter(pl.all_horizontal(pl.all().is_null()))
        .select(pl.len())
        .collect()
        .item()
    )
    return {
        "row_count": int(row_count),
        "columns": schema.names(),
        "schema": {name: str(dtype) for name, dtype in schema.items()},
        "null_counts": {k: int(v) for k, v in null_counts.items()},
        "empty_rows": int(empty_rows),
    }


def quality_warnings(profile: dict, expected_rows: int | None) -> list[str]:
    """Non-fatal findings: recorded in the log and manifest, not raised."""
    warnings: list[str] = []
    rows = profile["row_count"]
    if expected_rows is not None and rows != expected_rows:
        warnings.append(
            f"Row count {rows:,} differs from expected {expected_rows:,}."
        )
    if profile["empty_rows"]:
        warnings.append(
            f"{profile['empty_rows']} completely empty row(s) kept "
            "for the cleaning step."
        )
    all_null = [c for c, n in profile["null_counts"].items() if n == rows]
    if all_null:
        warnings.append(f"Columns with no values at all: {all_null}")
    return warnings


def write_and_profile(lf: pl.LazyFrame, output_path: Path) -> dict:
    """Stream to a temp Parquet file, check it, then move it into place."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = output_path.with_name(output_path.name + ".tmp")
    try:
        lf.sink_parquet(tmp, compression="zstd")
        profile = profile_parquet(tmp)
        if profile["row_count"] == 0:
            raise IngestionError("Source file contains a header but no rows.")
        os.replace(tmp, output_path)  # atomic: readers never see a partial file
    finally:
        if tmp.exists():
            tmp.unlink()
    return profile


# ---- Public entry point -----------------------------------------------------
def ingest_lendingclub(
    source: str | None = None,
    *,
    landing_dir: Path | None = None,
    raw_dir: Path | None = None,
    metadata_dir: Path | None = None,
    required_columns: list[str] | None = None,
    expected_rows: int | None = config.LENDINGCLUB_EXPECTED_ROWS,
    source_url: str | None = None,
    force: bool = False,
) -> dict:
    """Ingest LendingClub data and return the manifest dict.

    Safe to re-run: if the source file's checksum matches the last
    successful run and the Parquet file exists, the run is skipped.
    Use force=True to re-download (for URLs) and rebuild anyway.
    """
    source = source or config.LENDINGCLUB_SOURCE
    landing_dir = Path(landing_dir or config.LANDING_DIR / SOURCE_NAME)
    raw_dir = Path(raw_dir or config.RAW_DIR / SOURCE_NAME)
    metadata_dir = Path(metadata_dir or config.METADATA_DIR)
    if required_columns is None:
        required_columns = config.LENDINGCLUB_REQUIRED_COLUMNS
    if source_url is None:
        source_url = config.LENDINGCLUB_SOURCE_URL

    output_path = raw_dir / config.LENDINGCLUB_OUTPUT_NAME
    manifest_path = raw_dir / MANIFEST_NAME
    run_id = new_run_id()
    started = utc_now_iso()
    logger.info("[%s] LendingClub ingestion started (source=%s)", run_id, source)

    try:
        # 1) Locate (or download) the file and fingerprint it.
        local_path = resolve_source(source, landing_dir, force=force)
        logger.info("[%s] Computing SHA-256 of %s", run_id, local_path.name)
        source_sha = sha256_file(local_path)

        # 2) Idempotency: skip if this exact file was already ingested.
        previous = read_manifest(manifest_path)
        unchanged = (
            previous is not None
            and previous.get("source_sha256") == source_sha
            and output_path.exists()
        )
        if unchanged and not force:
            logger.info(
                "[%s] Source unchanged since run %s; skipping.",
                run_id, previous.get("run_id"),
            )
            append_run_log(
                {
                    "run_id": run_id,
                    "source": SOURCE_NAME,
                    "status": "skipped_unchanged",
                    "source_sha256": source_sha,
                    "started_at": started,
                    "finished_at": utc_now_iso(),
                },
                metadata_dir,
            )
            return {**previous, "status": "skipped_unchanged"}

        # 3) Check the header, then stream CSV -> Parquet and profile it.
        with tempfile.TemporaryDirectory() as workdir:
            csv_path = materialize_csv(local_path, Path(workdir))
            lf, columns = scan_raw_csv(csv_path)
            validate_columns(columns, required_columns, SOURCE_NAME)
            logger.info(
                "[%s] Header OK (%d columns); writing Parquet...",
                run_id, len(columns),
            )
            profile = write_and_profile(lf, output_path)

        warnings = quality_warnings(profile, expected_rows)
        for message in warnings:
            logger.warning("[%s] %s", run_id, message)

        # 4) Metadata.
        manifest = {
            "run_id": run_id,
            "status": "success",
            "source": SOURCE_NAME,
            "description": (
                "LendingClub loan-level data (raw, all columns as strings)"
            ),
            "source_url": source_url or None,
            "download_url": source if source.startswith("http") else None,
            "source_file": local_path.name,
            "source_sha256": source_sha,
            "source_size_bytes": local_path.stat().st_size,
            "retrieved_at": started,
            "finished_at": utc_now_iso(),
            "output_path": str(output_path),
            "output_sha256": sha256_file(output_path),
            "row_count": profile["row_count"],
            "column_count": len(profile["columns"]),
            "columns": profile["columns"],
            "schema": profile["schema"],
            "null_counts": profile["null_counts"],
            "required_columns": required_columns,
            "warnings": warnings,
            "pipeline_version": PIPELINE_VERSION,
            "git_commit": git_commit(),
        }
        write_json_atomic(manifest, manifest_path)
        append_run_log(
            {
                "run_id": run_id,
                "source": SOURCE_NAME,
                "status": "success",
                "row_count": profile["row_count"],
                "source_sha256": source_sha,
                "output_path": str(output_path),
                "started_at": started,
                "finished_at": manifest["finished_at"],
            },
            metadata_dir,
        )
        logger.info(
            "[%s] Wrote %s rows x %s columns -> %s",
            run_id, f"{profile['row_count']:,}", len(profile["columns"]),
            output_path,
        )
        return manifest

    except Exception as exc:
        logger.error("[%s] LendingClub ingestion failed: %s", run_id, exc)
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
            f"Unexpected error during LendingClub ingestion: {exc}"
        ) from exc


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest LendingClub loan data into data/raw/"
    )
    parser.add_argument(
        "--source",
        help="Local file path or http(s) URL (default: LENDINGCLUB_SOURCE)",
    )
    parser.add_argument(
        "--force", action="store_true",
        help="Re-download (for URLs) and rebuild even if unchanged",
    )
    args = parser.parse_args(argv)
    ingest_lendingclub(args.source, force=args.force)


if __name__ == "__main__":
    main()