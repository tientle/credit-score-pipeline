from pathlib import Path
import json

import pandas as pd
import streamlit as st


# Locate the project root relative to this Python file.
# This avoids hardcoding paths specific to one computer.
PROJECT_ROOT = Path(__file__).resolve().parents[1]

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