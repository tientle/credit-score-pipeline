"""
Tests for the Streamlit dashboard.

Uses small synthetic datasets to verify data loading,
error handling, data quality reporting, and reliability
without requiring the full LendingClub dataset.
"""

import json

import pandas as pd
import pytest

from dashboard import data_loader

from dashboard import charts
import plotly.graph_objects as go

from pathlib import Path
from streamlit.testing.v1 import AppTest


# --------------------------------------------------
# CSV AND JSON LOADING
# --------------------------------------------------

def test_load_csv(tmp_path, monkeypatch):
    """Verify that analytical CSV files load correctly."""

    # Create a temporary analytical dataset
    sample = pd.DataFrame({
        "fico_band": ["660-679", "680-699"],
        "loans": [100, 200],
        "default_rate": [0.25, 0.20]
    })

    sample.to_csv(
        tmp_path / "test_loans.csv",
        index=False
    )

    # Redirect the loader to the temporary directory
    monkeypatch.setattr(
        data_loader,
        "ANALYSIS_DIR",
        tmp_path
    )

    data_loader.load_csv.clear()

    result = data_loader.load_csv("test_loans.csv")

    # Verify the returned data
    pd.testing.assert_frame_equal(result, sample)


def test_load_json(tmp_path, monkeypatch):
    """Verify that JSON metadata loads correctly."""

    sample = {
        "eligible": 300,
        "train": 240,
        "test": 60
    }

    path = tmp_path / "test_metadata.json"

    path.write_text(json.dumps(sample))

    monkeypatch.setattr(
        data_loader,
        "ANALYSIS_DIR",
        tmp_path
    )

    data_loader.load_json.clear()

    result = data_loader.load_json(
        "test_metadata.json"
    )

    assert result == sample


# --------------------------------------------------
# ERROR HANDLING
# --------------------------------------------------

def test_missing_csv(tmp_path, monkeypatch):
    """Verify that missing CSV files raise an error."""

    monkeypatch.setattr(
        data_loader,
        "ANALYSIS_DIR",
        tmp_path
    )

    data_loader.load_csv.clear()

    with pytest.raises(FileNotFoundError):
        data_loader.load_csv("nonexistent.csv")


def test_missing_json(tmp_path, monkeypatch):
    """Verify that missing JSON files raise an error."""

    monkeypatch.setattr(
        data_loader,
        "ANALYSIS_DIR",
        tmp_path
    )

    data_loader.load_json.clear()

    with pytest.raises(FileNotFoundError):
        data_loader.load_json("nonexistent.json")


def test_missing_pipeline_metadata(tmp_path, monkeypatch):
    """Return None when neither metadata source is available."""

    # Simulate missing local pipeline outputs.
    monkeypatch.setattr(
        data_loader, "CLEAN_DIR", tmp_path
    )

    # Simulate a missing published snapshot.
    monkeypatch.setattr(
        data_loader,
        "SNAPSHOT_PATH",
        tmp_path / "missing_snapshot.json"
    )

    data_loader.load_pipeline_metadata.clear()

    assert data_loader.load_pipeline_metadata() is None

def test_pipeline_metadata_snapshot(tmp_path, monkeypatch):
    """Use the published snapshot when local metadata is unavailable."""

    snapshot = {
        "manifest": {
            "run_id": "test-snapshot-run"
        },
        "quality": {
            "clean_rows": 990
        }
    }

    # Create a temporary published snapshot.
    snapshot_path = tmp_path / "pipeline_metadata.json"

    snapshot_path.write_text(
        json.dumps(snapshot),
        encoding="utf-8"
    )

    # Redirect the loader to temporary test files.
    monkeypatch.setattr(
        data_loader, "CLEAN_DIR", tmp_path
    )

    monkeypatch.setattr(
        data_loader, "SNAPSHOT_PATH", snapshot_path
    )

    data_loader.load_pipeline_metadata.clear()

    result = data_loader.load_pipeline_metadata()

    assert result["source"] == "snapshot"
    assert result["manifest"]["run_id"] == "test-snapshot-run"
    assert result["quality"]["clean_rows"] == 990

def test_local_metadata_priority(tmp_path, monkeypatch):
    """Prefer local pipeline metadata over a published snapshot."""

    # Create local transformation metadata.
    manifest = {
        "run_id": "test-local-run"
    }

    quality = {
        "clean_rows": 1000
    }

    (tmp_path / "latest.json").write_text(
        json.dumps(manifest),
        encoding="utf-8"
    )

    # Create the corresponding local run directory.
    run_dir = tmp_path / "runs" / "test-local-run"
    run_dir.mkdir(parents=True)

    (run_dir / "quality_report.json").write_text(
        json.dumps(quality),
        encoding="utf-8"
    )

    # Create an older published snapshot.
    snapshot_path = tmp_path / "pipeline_metadata.json"

    snapshot_path.write_text(
        json.dumps({
            "manifest": {
                "run_id": "test-snapshot-run"
            },
            "quality": {
                "clean_rows": 990
            }
        }),
        encoding="utf-8"
    )

    monkeypatch.setattr(
        data_loader, "CLEAN_DIR", tmp_path
    )

    monkeypatch.setattr(
        data_loader, "SNAPSHOT_PATH", snapshot_path
    )

    data_loader.load_pipeline_metadata.clear()

    result = data_loader.load_pipeline_metadata()

    assert result["source"] == "local"
    assert result["manifest"]["run_id"] == "test-local-run"
    assert result["quality"]["clean_rows"] == 1000

# --------------------------------------------------
# DATA SOURCE MODES
# --------------------------------------------------

def test_snapshot_mode(monkeypatch):
    """Verify snapshot mode without database credentials."""

    monkeypatch.delenv(
        "DASHBOARD_DB_PASSWORD",
        raising=False
    )

    assert data_loader.get_data_mode() == "snapshot"


def test_database_mode(monkeypatch):
    """Verify database mode with configured credentials."""

    monkeypatch.setenv(
        "DASHBOARD_DB_PASSWORD",
        "test-password"
    )

    assert data_loader.get_data_mode() == "database"

    # --------------------------------------------------
# SAMPLE DATA QUALITY REPORT
# --------------------------------------------------

@pytest.fixture
def sample_quality():
    """
    Create a small synthetic quality report that
    follows the structure of our actual pipeline report.
    """

    return {
        "rows": 1000,
        "clean_rows": 990,
        "rejected_rows": 10,
        "exact_duplicates_removed": 0,
        "economic_data_missing": 0,
        "missing_optional_columns": [],
        "clean_null_counts": {
            "loan_id": 0,
            "issue_date": 0,
            "loan_amount": 0,
            "fico_score": 0,
            "emp_length": 99,
            "dti": 10,
            "annual_income": 0,
            "default_flag": 200
        }
    }

# --------------------------------------------------
# DATA QUALITY CALCULATIONS
# --------------------------------------------------

def test_validation_summary(sample_quality):
    """Verify that validation results are reported accurately."""

    result = data_loader.build_validation_summary(
        sample_quality
    )

    # Convert the table into a dictionary for easy testing
    checks = result.set_index(
        "Validation check"
    )["Result"].to_dict()

    assert checks["Invalid records rejected"] == 10
    assert checks["Exact duplicates removed"] == 0
    assert checks["Missing FICO scores"] == 0
    assert checks["Missing economic data matches"] == 0

    # Verify that all eight validation checks are present
    assert len(result) == 8


def test_missing_values_summary(sample_quality):
    """Verify missing-value counts and percentages."""

    result = data_loader.build_missing_values_summary(
        sample_quality
    )

    result = result.set_index(
        "Borrower characteristic"
    )

    # 99 missing records out of 990 = 10%
    assert result.loc[
        "Employment length",
        "Percentage missing"
    ] == "10.00%"

    # 10 missing records out of 990 = 1.01%
    assert result.loc[
        "Debt-to-income ratio",
        "Percentage missing"
    ] == "1.01%"

    assert result.loc[
        "Annual income",
        "Percentage missing"
    ] == "0.00%"

    # Repayment outcomes should be excluded
    assert len(result) == 3


def test_small_nonzero_missing_rate(sample_quality):
    """Ensure small nonzero rates are not displayed as zero."""

    sample_quality["clean_rows"] = 100000

    sample_quality["clean_null_counts"][
        "annual_income"
    ] = 1

    result = data_loader.build_missing_values_summary(
        sample_quality
    )

    result = result.set_index(
        "Borrower characteristic"
    )

    assert result.loc[
        "Annual income",
        "Percentage missing"
    ] == "<0.01%"

# --------------------------------------------------
# PIPELINE CONSISTENCY
# --------------------------------------------------

@pytest.mark.parametrize(
    "transformation_id, modeling_id, expected",
    [
        ("run-001", "run-001", True),
        ("run-001", "run-002", False),
        ("run-001", None, None),
        (None, "run-001", None),
        (None, None, None)
    ]
)
def test_run_consistency(
    transformation_id,
    modeling_id,
    expected
):
    """Verify matching, mismatched and missing run identifiers."""

    manifest = {
        "run_id": transformation_id
    }

    model_metadata = {
        "source": {
            "run_id": modeling_id
        }
    }

    result = data_loader.check_run_consistency(
        manifest,
        model_metadata
    )

    assert result is expected

# --------------------------------------------------
# CHART VALIDATION
# --------------------------------------------------

def test_pipeline_record_chart():
    """Verify that pipeline record counts are plotted accurately."""

    fig = charts.pipeline_record_chart(
        raw_rows=1000,
        clean_rows=990,
        eligible_rows=790
    )

    # Verify that the function returns a Plotly figure
    assert isinstance(fig, go.Figure)

    # Extract plotted values across all chart traces
    plotted_values = {
        str(category): int(value)
        for trace in fig.data
        for category, value in zip(trace.y, trace.x)
    }

    assert plotted_values == {
        "Raw records": 1000,
        "Cleaned records": 990,
        "Eligible for modeling": 790
    }

    # Verify horizontal bar orientation
    assert all(
        trace.orientation == "h"
        for trace in fig.data
    )

def test_missing_values_chart(sample_quality):
    """Verify that missing-value rates are plotted correctly."""

    fig = charts.missing_values_chart(
        sample_quality["clean_null_counts"],
        sample_quality["clean_rows"]
    )

    assert isinstance(fig, go.Figure)

    # Extract percentages from the chart
    plotted_values = {
        str(category): float(value)
        for trace in fig.data
        for category, value in zip(trace.y, trace.x)
    }

    # Compare plotted percentages with expected values
    assert plotted_values[
        "Employment length"
    ] == pytest.approx(10.0)

    assert plotted_values[
        "Debt-to-income ratio"
    ] == pytest.approx(10 / 990 * 100)

    assert plotted_values[
        "Annual income"
    ] == 0

    # Repayment outcomes should not appear
    assert len(plotted_values) == 3

def test_missing_values_chart_small_percentage():
    """Ensure small nonzero rates have accurate labels."""

    null_counts = {
        "emp_length": 10000,
        "dti": 100,
        "annual_income": 1
    }

    fig = charts.missing_values_chart(
        null_counts,
        clean_rows=100000
    )

    # Extract the text labels displayed on the bars
    labels = {
        str(category): str(label)
        for trace in fig.data
        for category, label in zip(trace.y, trace.text)
    }

    assert labels["Employment length"] == "10.00%"
    assert labels["Debt-to-income ratio"] == "0.10%"
    assert labels["Annual income"] == "<0.01%"

# --------------------------------------------------
# STREAMLIT APPLICATION SMOKE TESTS
# --------------------------------------------------

APP_PATH = (
    Path(__file__).resolve().parents[1]
    / "dashboard"
    / "app.py"
)


@pytest.mark.parametrize(
    "page",
    [
        "Overview",
        "Borrower Insights",
        "Loan Pricing",
        "Model Comparison",
        "Data Quality & Pipeline"
    ]
)
def test_dashboard_pages(page, monkeypatch):
    """
    Verify that each dashboard page renders
    without raising an unhandled exception.
    """

    # Import the dashboard modules correctly
    monkeypatch.syspath_prepend(
        str(APP_PATH.parent)
    )

    # Load the application module's data loader
    import data_loader as app_loader

    # Force snapshot mode so tests do not
    # require a running PostgreSQL database
    monkeypatch.setattr(
        app_loader,
        "get_data_mode",
        lambda: "snapshot"
    )

    # Initialize the Streamlit testing environment
    app = AppTest.from_file(
        str(APP_PATH),
        default_timeout=30
    )

    # Run the application
    app.run()

    assert len(app.exception) == 0

    # Simulate selecting a page in the sidebar
    app.sidebar.radio[0].set_value(page).run()

    # Verify that the selected page renders
    assert len(app.exception) == 0