"""Central configuration for the ingestion layer.

Every value can be overridden with an environment variable (see `.env.example`),
so the same code runs unchanged on a laptop, in Docker and inside Airflow.
Ingestion functions accept explicit arguments that take precedence over these
defaults, which also keeps them easy to test.
"""

from __future__ import annotations

import os
from pathlib import Path

try:  # python-dotenv is optional; plain environment variables work too.
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


def _env_list(name: str, default: list[str]) -> list[str]:
    raw = os.getenv(name)
    if not raw:
        return default
    return [item.strip() for item in raw.split(",") if item.strip()]


def _env_int(name: str, default: int | None) -> int | None:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

# ---- Paths -----------------------------------------------------------------
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_ROOT / "data"))
LANDING_DIR = DATA_DIR / "landing"  # original files exactly as received
RAW_DIR = DATA_DIR / "raw"  # faithful Parquet copies of the landing files
METADATA_DIR = DATA_DIR / "metadata"  # manifests + run log
LOG_DIR = Path(os.getenv("LOG_DIR", PROJECT_ROOT / "logs"))

# ---- LendingClub -------------------------------------------------------------
# Full LendingClub "accepted loans" dataset (2007-2018Q4), CC0 license,
# mirrored on Hugging Face. Downloaded once into data/landing/lendingclub/.
LENDINGCLUB_SOURCE_URL = os.getenv(
    "LENDINGCLUB_SOURCE_URL",
    "https://huggingface.co/datasets/codesignal/lending-club-loan-accepted",
)
LENDINGCLUB_SOURCE = os.getenv(
    "LENDINGCLUB_SOURCE",
    "https://huggingface.co/datasets/codesignal/lending-club-loan-accepted"
    "/resolve/main/accepted_2007_to_2018Q4.csv",
)
LENDINGCLUB_OUTPUT_NAME = "loans.parquet"

# Columns downstream steps depend on. Ingestion fails fast if any is missing,
# so a wrong or changed file is caught here instead of three steps later.
LENDINGCLUB_REQUIRED_COLUMNS = _env_list(
    "LENDINGCLUB_REQUIRED_COLUMNS",
    [
        "id",
        "loan_amnt",
        "term",
        "int_rate",
        "grade",
        "sub_grade",
        "annual_inc",
        "dti",
        "fico_range_low",
        "fico_range_high",
        "issue_d",
        "loan_status",
    ],
)
# Expected row count of the raw file (verified 2026-11-29: 2,260,668 loans
# + 33 summary rows at the end of the CSV). A mismatch only logs a warning.
LENDINGCLUB_EXPECTED_ROWS = _env_int("LENDINGCLUB_EXPECTED_ROWS", 2_260_701)

# ---- FRED --------------------------------------------------------------------
# Public CSV endpoint behind every FRED chart; it needs no API key, so there is
# no secret to manage for this source.
FRED_GRAPH_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"
FRED_SERIES = _env_list("FRED_SERIES", ["UNRATE"])
FRED_START_DATE = os.getenv("FRED_START_DATE", "2005-01-01")
FRED_END_DATE = os.getenv("FRED_END_DATE") or None
FRED_OUTPUT_NAME = "unemployment.parquet"
FRED_TIMEOUT_SECONDS = 30
FRED_MAX_RETRIES = 3
FRED_BACKOFF_SECONDS = 2.0