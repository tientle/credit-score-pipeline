"""Integration test: runs the WHOLE pipeline on a tiny fake dataset.

Unit tests check each step alone. This test checks that the steps fit together:
each step's output must be exactly what the next step expects.

    ingest LendingClub + ingest FRED -> transform -> load PostgreSQL -> train -> analyze

It uses ~250 made-up loans and a fake FRED response, so it needs no internet and
finishes in seconds. Like tests/test_storage.py, it needs an EMPTY disposable
database in TEST_DATABASE_URL (CI provides one) and skips without it.
"""
from __future__ import annotations

import csv
import json
import os
from datetime import date
from pathlib import Path

import psycopg
import pytest

from src.ingestion.fred import ingest_fred
from src.ingestion.lendingclub import ingest_lendingclub
from src.modeling.analyze import analyze
from src.modeling.train import train
from src.storage.load import load_database
from src.transformation.pipeline import transform

MONTHS = [date(year, month, 1) for year in (2014, 2015, 2016) for month in range(1, 13)]
LOANS_PER_MONTH = 7
GRADES = ["A", "B", "C", "D", "E"]


def write_fake_lendingclub(path: Path) -> int:
    """Write a small LendingClub-style CSV. Returns how many loans have a final outcome."""
    header = ["id", "loan_amnt", "term", "int_rate", "grade", "sub_grade", "annual_inc", "dti",
              "fico_range_low", "fico_range_high", "issue_d", "loan_status",
              "emp_length", "home_ownership", "verification_status", "purpose",
              "addr_state", "application_type"]
    resolved = 0
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        loan_id = 1000
        for month in MONTHS:
            for k in range(LOANS_PER_MONTH):
                loan_id += 1
                fico_low = 660 + (loan_id * 7) % 120          # spread across FICO bands
                if k == 6:
                    status = "Current"                        # unresolved: excluded from modeling
                elif (loan_id % 4 == 0) or (fico_low < 690 and loan_id % 3 == 0):
                    status = "Charged Off"                    # default (lower FICO defaults more)
                else:
                    status = "Fully Paid"
                resolved += status != "Current"
                grade = GRADES[loan_id % len(GRADES)]
                writer.writerow([
                    loan_id, 5000 + 250 * (loan_id % 40), " 36 months" if loan_id % 2 else " 60 months",
                    f"{8 + (loan_id % 15)}.5%", grade, f"{grade}{1 + loan_id % 5}",
                    40000 + 1000 * (loan_id % 60), 10 + (loan_id % 20),
                    fico_low, fico_low + 4, month.strftime("%b-%Y"), status,
                    f"{loan_id % 10} years", "RENT" if loan_id % 2 else "MORTGAGE",
                    "Verified" if loan_id % 3 else "Not Verified",
                    "debt_consolidation" if loan_id % 2 else "credit_card",
                    "NC" if loan_id % 2 else "CA", "Individual",
                ])
    return resolved


def fake_fred_response(_url: str) -> str:
    """Stands in for the FRED website: monthly unemployment from 2013 to 2017."""
    rows = ["observation_date,UNRATE"]
    for year in range(2013, 2018):
        for month in range(1, 13):
            rows.append(f"{year}-{month:02d}-01,{4.0 + (year - 2013) * 0.3 + month * 0.01:.1f}")
    return "\n".join(rows) + "\n"


@pytest.fixture
def database_url(monkeypatch):
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to an empty disposable PostgreSQL database")
    with psycopg.connect(url, autocommit=True) as conn:
        if conn.execute("SELECT to_regnamespace('credit')").fetchone()[0] is not None:
            pytest.fail("TEST_DATABASE_URL already has a credit schema; refusing to modify it")
    # load_database() and analyze() read DATABASE_URL, so point them at the test database.
    monkeypatch.setenv("DATABASE_URL", url)
    try:
        yield url
    finally:
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute("DROP SCHEMA IF EXISTS credit CASCADE")


def test_pipeline_runs_end_to_end(tmp_path, database_url):
    data = tmp_path / "data"
    csv_path = tmp_path / "fake_loans.csv"
    resolved_loans = write_fake_lendingclub(csv_path)
    total_loans = len(MONTHS) * LOANS_PER_MONTH

    # 1) Ingestion (Person 1): both sources land as raw Parquet with a manifest.
    lc = ingest_lendingclub(
        str(csv_path),
        landing_dir=data / "landing/lendingclub",
        raw_dir=data / "raw/lendingclub",
        metadata_dir=data / "metadata",
        expected_rows=None,
    )
    fred = ingest_fred(
        start_date="2013-01-01",
        landing_dir=data / "landing/fred",
        raw_dir=data / "raw/fred",
        metadata_dir=data / "metadata",
        fetcher=fake_fred_response,
    )
    assert (data / "raw/lendingclub/loans.parquet").exists()
    assert (data / "raw/fred/unemployment.parquet").exists()
    assert lc and fred

    # 2) Transformation (Person 2): reads Person 1's files, publishes a clean run.
    manifest = transform(raw_dir=data / "raw", clean_dir=data / "clean")
    assert manifest["outputs"]["loans"]["rows"] == total_loans
    manifest_path = data / "clean/latest.json"
    assert json.loads(manifest_path.read_text())["run_id"] == manifest["run_id"]

    # 3) Storage (Person 2): loads that run into PostgreSQL.
    load_database(manifest_path=manifest_path)
    with psycopg.connect(database_url) as conn:
        assert conn.execute("SELECT count(*) FROM credit.loans").fetchone()[0] == total_loans
        in_db_resolved = conn.execute(
            "SELECT count(*) FROM credit.loan_analysis WHERE default_flag IS NOT NULL"
        ).fetchone()[0]
        missing_economy = conn.execute(
            "SELECT count(*) FROM credit.loan_features WHERE economic_data_missing"
        ).fetchone()[0]
    assert in_db_resolved == resolved_loans
    assert missing_economy == 0   # every loan matched an unemployment rate

    # 4) Modeling (Person 3): trains both models from the clean files.
    analysis_dir = data / "analysis"
    metrics = train(manifest_path=manifest_path, output_dir=analysis_dir)
    population = metrics["population"]
    assert population["eligible"] == resolved_loans          # files and database agree
    assert population["train"] + population["test"] == resolved_loans
    for model in ("baseline", "expanded"):
        assert 0.0 <= metrics[model]["roc_auc"] <= 1.0
    assert (analysis_dir / "model_metrics.csv").exists()

    # 5) Analysis (Person 3): SQL summaries exported for the dashboard (Person 5).
    result = analyze(output_dir=analysis_dir)
    for name in ("default_rate_by_fico", "default_rate_by_grade",
                 "interest_vs_default", "overlooked_segments"):
        assert (analysis_dir / f"{name}.csv").exists()
    assert result["rows"]["default_rate_by_grade"] == len(GRADES)
