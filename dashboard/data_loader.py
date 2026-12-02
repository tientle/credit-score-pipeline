from pathlib import Path
import json

import pandas as pd
import streamlit as st

import os

import psycopg
from dotenv import load_dotenv


# Locate the project root relative to this Python file.
# This avoids hardcoding paths specific to one computer.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Load local environment variables without overriding
# variables already configured by Docker or the host.
load_dotenv(PROJECT_ROOT / ".env")

# Directories containing pipeline outputs
ANALYSIS_DIR = PROJECT_ROOT / "data" / "analysis"
CLEAN_DIR = PROJECT_ROOT / "data" / "clean"

# Portable metadata for standalone dashboard deployments
SNAPSHOT_PATH = (
    PROJECT_ROOT
    / "dashboard"
    / "snapshots"
    / "pipeline_metadata.json"
)


@st.cache_data(ttl=300)
def load_csv(filename: str) -> pd.DataFrame:
    """
    Load a precomputed analytical CSV file.

    Cache results for five minutes to avoid repeatedly
    reading the same file during dashboard interactions.
    """

    file_path = ANALYSIS_DIR / filename

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Analysis file not found: {filename}"
        )

    return pd.read_csv(file_path)


@st.cache_data(ttl=300)
def load_json(filename: str) -> dict:
    """
    Load a JSON file containing analytical results
    or model metadata.
    """

    file_path = ANALYSIS_DIR / filename

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Analysis file not found: {filename}"
        )

    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)

def get_data_mode() -> str:
    """
    Determine whether database access is configured.

    Without database credentials, the dashboard
    operates using precomputed analytical exports.
    """

    if os.getenv("DASHBOARD_DB_PASSWORD"):
        return "database"

    return "snapshot"

def get_db_connection():
    """
    Create a read-only PostgreSQL connection.

    Credentials are loaded from environment variables
    rather than hardcoded into the application.
    """

    password = os.getenv("DASHBOARD_DB_PASSWORD")

    if not password:
        raise RuntimeError(
            "Dashboard database credentials are not configured."
        )

    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "credit"),
        user="dashboard_reader",
        password=password,
        connect_timeout=5
    )

@st.cache_data(ttl=300)
def load_database_summary() -> dict:
    """
    Retrieve summary metrics from PostgreSQL.

    Perform aggregation inside the database instead
    of transferring millions of records to Streamlit.
    """

    with get_db_connection() as conn:
        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT COUNT(*)
                FROM credit.loans;
            """)

            total_loans = cursor.fetchone()[0]

    return {
        "total_loans": total_loans
    }


# --------------------------------------------------
# PIPELINE METADATA
# --------------------------------------------------

@st.cache_data(ttl=300)
def load_pipeline_metadata():
    """
    Load pipeline metadata from the latest local transformation
    run or fall back to a published metadata snapshot.
    """

    # Prioritize locally generated pipeline metadata.
    latest_path = CLEAN_DIR / "latest.json"

    if latest_path.is_file():

        with latest_path.open("r", encoding="utf-8") as file:
            manifest = json.load(file)

        # Locate the quality report for the same run.
        run_id = manifest["run_id"]

        quality_path = (
            CLEAN_DIR
            / "runs"
            / run_id
            / "quality_report.json"
        )

        if quality_path.is_file():

            with quality_path.open(
                "r", encoding="utf-8"
            ) as file:
                quality_report = json.load(file)

            return {
                "manifest": manifest,
                "quality": quality_report,
                "source": "local"
            }

    # Fall back to the published aggregate snapshot.
    # This supports deployments without a local pipeline.
    if SNAPSHOT_PATH.is_file():

        with SNAPSHOT_PATH.open(
            "r", encoding="utf-8"
        ) as file:
            snapshot = json.load(file)

        return {
            "manifest": snapshot["manifest"],
            "quality": snapshot["quality"],
            "source": "snapshot"
        }

    # Neither source is available.
    # The dashboard will display its existing empty state.
    return None

# --------------------------------------------------
# DATA QUALITY SUMMARY
# --------------------------------------------------

def build_validation_summary(quality):
    """
    Convert technical data quality results into
    a reader-friendly summary table.
    """

    # Retrieve missing-value counts after cleaning
    null_counts = quality["clean_null_counts"]

    # Map technical report fields to descriptive labels
    checks = [
        (
            "Invalid records rejected",
            quality["rejected_rows"]
        ),
        (
            "Exact duplicates removed",
            quality["exact_duplicates_removed"]
        ),
        (
            "Missing loan identifiers",
            null_counts["loan_id"]
        ),
        (
            "Missing loan issue dates",
            null_counts["issue_date"]
        ),
        (
            "Missing loan amounts",
            null_counts["loan_amount"]
        ),
        (
            "Missing FICO scores",
            null_counts["fico_score"]
        ),
        (
            "Missing economic data matches",
            quality["economic_data_missing"]
        ),
        (
            "Missing optional columns",
            len(quality["missing_optional_columns"])
        )
    ]

    # Return a structured table for the dashboard
    return pd.DataFrame(
        checks,
        columns=["Validation check", "Result"]
    )

# --------------------------------------------------
# MISSING VALUE SUMMARY
# --------------------------------------------------

def build_missing_values_summary(quality):
    """
    Summarize missing borrower information using
    exact counts and percentages.
    """

    null_counts = quality["clean_null_counts"]
    clean_rows = quality["clean_rows"]

    field_labels = {
        "emp_length": "Employment length",
        "dti": "Debt-to-income ratio",
        "annual_income": "Annual income"
    }

    records = []

    for column, label in field_labels.items():

        count = null_counts[column]
        percentage = count / clean_rows * 100

        # Preserve small but nonzero percentages
        formatted_percentage = (
            "<0.01%"
            if 0 < percentage < 0.01
            else f"{percentage:.2f}%"
        )

        records.append({
            "Borrower characteristic": label,
            "Missing records": f"{count:,}",
            "Percentage missing": formatted_percentage
        })

    return pd.DataFrame(records)

# --------------------------------------------------
# PIPELINE TRACEABILITY
# --------------------------------------------------

def build_traceability_summary(manifest):
    """
    Convert transformation metadata into a
    reader-friendly summary of data provenance.
    """

    # Format the transformation timestamp
    from datetime import datetime

    finished_at = datetime.fromisoformat(
        manifest["finished_at"]
    )

    formatted_date = finished_at.strftime(
        "%B %d, %Y, %H:%M UTC"
    )

    # Retrieve output record counts
    outputs = manifest["outputs"]

    records = [
        (
            "Latest transformation",
            formatted_date
        ),
        (
            "Loan data source",
            "LendingClub"
        ),
        (
            "Economic data source",
            "FRED"
        ),
        (
            "Economic data lag",
            f"{manifest['economic_lag_months']} months"
        ),
        (
            "Cleaned loan records",
            f"{outputs['loans']['rows']:,}"
        ),
        (
            "Economic observations",
            f"{outputs['economy']['rows']:,}"
        )
    ]

    return pd.DataFrame(
        records,
        columns=["Pipeline information", "Details"]
    )

# --------------------------------------------------
# PIPELINE CONSISTENCY
# --------------------------------------------------

def check_run_consistency(manifest, model_metadata):
    """
    Check whether model results were generated
    from the same transformation run.
    """

    transformation_run = manifest.get("run_id")

    modeling_run = model_metadata.get(
        "source", {}
    ).get("run_id")

    # Missing identifiers prevent verification
    if not transformation_run or not modeling_run:
        return None

    # Compare the two run identifiers
    return transformation_run == modeling_run