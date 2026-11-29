"""Use an EMPTY disposable database: TEST_DATABASE_URL=... pytest tests/test_storage.py.

The schema is removed after each test. Never point this at a shared database.
"""
import copy
import os
from pathlib import Path

import polars as pl
import psycopg
import pytest

from src.ingestion.utils import sha256_file
from src.storage.load import load_run
from tests.test_transformation import publish_fixture


@pytest.fixture
def database():
    url = os.getenv("TEST_DATABASE_URL")
    if not url:
        pytest.skip("Set TEST_DATABASE_URL to an empty disposable PostgreSQL database")
    with psycopg.connect(url, autocommit=True) as conn:
        if conn.execute("SELECT to_regnamespace('credit')").fetchone()[0] is not None:
            pytest.fail("TEST_DATABASE_URL already has a credit schema; refusing to modify it")
        try:
            yield conn
        finally:
            conn.execute("DROP SCHEMA IF EXISTS credit CASCADE")


def test_load_is_idempotent_and_views_match(tmp_path, database):
    manifest = publish_fixture(tmp_path)
    load_run(database, manifest)
    load_run(database, manifest)
    assert database.execute("SELECT count(*) FROM credit.loans").fetchone()[0] == 2
    assert database.execute("SELECT count(*) FROM credit.pipeline_runs").fetchone()[0] == 1
    expected = pl.read_parquet(manifest["outputs"]["loan_features"]["path"]).sort("loan_id")
    rows = database.execute("SELECT * FROM credit.loan_features ORDER BY loan_id").fetchall()
    assert rows == list(expected.iter_rows())
    with pytest.raises(psycopg.errors.CheckViolation):
        database.execute("UPDATE credit.loans SET default_flag=1 WHERE loan_id=1")
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        database.execute("UPDATE credit.loans SET run_id='unknown' WHERE loan_id=1")


def test_failed_load_rolls_back_all_changes(tmp_path, database):
    manifest = publish_fixture(tmp_path)
    load_run(database, manifest)
    bad = copy.deepcopy(manifest)
    bad["run_id"] += "-bad"
    path = Path(bad["outputs"]["loans"]["path"])
    pl.read_parquet(path).with_columns(pl.lit(-1.0).alias("loan_amount")).write_parquet(path)
    bad["outputs"]["loans"]["sha256"] = sha256_file(path)
    with pytest.raises(psycopg.errors.CheckViolation):
        load_run(database, bad)
    assert database.execute("SELECT count(*) FROM credit.pipeline_runs").fetchone()[0] == 1
    assert database.execute("SELECT min(loan_amount) FROM credit.loans").fetchone()[0] == 10000


def test_checksum_guard(tmp_path):
    manifest = publish_fixture(tmp_path)
    Path(manifest["outputs"]["loans"]["path"]).write_bytes(b"tampered")
    with pytest.raises(ValueError, match="Checksum mismatch"):
        load_run(None, manifest)
