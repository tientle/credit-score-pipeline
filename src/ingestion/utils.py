"""Shared helpers for every ingestion source.

Keeping logging, checksums, atomic writes and metadata handling in one place
means a new source only has to implement "fetch" and "parse".
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from src.ingestion import config

PIPELINE_VERSION = "0.1.0"


class IngestionError(RuntimeError):
    """Raised when a source cannot be ingested safely.

    Airflow marks the task as failed on any uncaught exception, so raising this
    is enough to stop downstream tasks from reading bad or partial data.
    """


# ---- Logging -------------------------------------------------------------------
def get_logger(name: str, log_dir: Path | None = None) -> logging.Logger:
    """Logger that writes to stderr and to logs/ingestion.log."""
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())
    logger.propagate = False
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")

    stream = logging.StreamHandler()
    stream.setFormatter(fmt)
    logger.addHandler(stream)

    log_dir = Path(log_dir or config.LOG_DIR)
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_dir / "ingestion.log", encoding="utf-8")
        file_handler.setFormatter(fmt)
        logger.addHandler(file_handler)
    except OSError as exc:  # read-only filesystem etc. -> keep console logging
        logger.warning("File logging disabled (%s)", exc)
    return logger


# ---- Small utilities -------------------------------------------------------------
def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def new_run_id() -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}-{uuid.uuid4().hex[:8]}"


def sha256_file(path: Path, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def git_commit() -> str | None:
    """Current commit hash, recorded so every dataset can be traced to code."""
    try:
        out = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=config.PROJECT_ROOT,
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
        return out.stdout.strip() or None
    except (OSError, subprocess.SubprocessError):
        return None


def validate_columns(actual: Iterable[str], required: Iterable[str], source: str) -> None:
    missing = [col for col in required if col not in set(actual)]
    if missing:
        raise IngestionError(
            f"{source}: missing required column(s) {missing}. "
            "Check that the right file was used, or update the required-column list in config.py."
        )


# ---- Atomic writes ---------------------------------------------------------------
def write_parquet_atomic(df: Any, path: Path) -> None:
    """Write to a temp file and rename, so readers never see a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        df.write_parquet(tmp, compression="zstd")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def write_bytes_atomic(data: bytes, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def write_json_atomic(obj: dict, path: Path) -> None:
    write_bytes_atomic(
        json.dumps(obj, indent=2, ensure_ascii=False, default=str).encode("utf-8"), path
    )


# ---- Metadata --------------------------------------------------------------------
def read_manifest(path: Path) -> dict | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def append_run_log(record: dict, metadata_dir: Path) -> None:
    """Append one line per run (success, skip or failure) to an audit log."""
    metadata_dir.mkdir(parents=True, exist_ok=True)
    with open(metadata_dir / "ingestion_runs.jsonl", "a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def schema_as_dict(df: Any) -> dict[str, str]:
    return {name: str(dtype) for name, dtype in df.schema.items()}