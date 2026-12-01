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