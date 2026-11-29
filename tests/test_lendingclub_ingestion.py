"""Tests for LendingClub ingestion: file creation, expected columns, errors.

All tests use a tiny fake CSV (see conftest.py), never the real dataset.
"""

from __future__ import annotations

import gzip
import json
import zipfile

import polars as pl
import pytest

from src.ingestion.lendingclub import ingest_lendingclub
from src.ingestion.utils import IngestionError
from tests.conftest import LC_HEADER, LC_ROWS, REQUIRED


def run(source, dirs, **kwargs):
    kwargs.setdefault("expected_rows", None)
    return ingest_lendingclub(
        str(source),
        landing_dir=dirs["landing"],
        raw_dir=dirs["raw"],
        metadata_dir=dirs["metadata"],
        required_columns=REQUIRED,
        **kwargs,
    )


def run_log(dirs):
    path = dirs["metadata"] / "ingestion_runs.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()]


# ---- Happy path ---------------------------------------------------------------
def test_creates_parquet_and_manifest(lc_csv, dirs):
    manifest = run(lc_csv, dirs)

    assert (dirs["raw"] / "loans.parquet").exists()
    assert (dirs["raw"] / "loans.manifest.json").exists()
    assert manifest["status"] == "success"
    assert manifest["row_count"] == len(LC_ROWS)
    assert not list(dirs["raw"].glob("*.tmp")), "temp files must be removed"


def test_all_source_columns_preserved_as_strings(lc_csv, dirs):
    run(lc_csv, dirs)
    df = pl.read_parquet(dirs["raw"] / "loans.parquet")

    assert df.columns == LC_HEADER.split(",")
    assert set(REQUIRED) <= set(df.columns)
    assert all(dtype == pl.String for dtype in df.schema.values())
    # Raw values are not altered: "%" and the leading space survive.
    assert df["int_rate"][0] == "13.56%"
    assert df["term"][0] == " 36 months"
    assert df["annual_inc"][2] is None


def test_manifest_records_lineage(lc_csv, dirs):
    url = "https://example.org/lendingclub"
    manifest = run(lc_csv, dirs, source_url=url)
    saved = json.loads((dirs["raw"] / "loans.manifest.json").read_text())

    expected_keys = (
        "run_id", "retrieved_at", "source_sha256", "output_sha256",
        "columns", "schema", "null_counts", "source_url", "pipeline_version",
    )
    for key in expected_keys:
        assert key in saved, key
    assert saved["source_url"] == url
    assert saved["null_counts"]["annual_inc"] == 1
    assert manifest["run_id"] == run_log(dirs)[-1]["run_id"]


@pytest.mark.parametrize("compression", ["gz", "zip"])
def test_compressed_sources(compression, lc_csv, dirs):
    if compression == "gz":
        src = lc_csv.with_name("loans.csv.gz")
        src.write_bytes(gzip.compress(lc_csv.read_bytes()))
    else:
        src = lc_csv.with_name("loans.zip")
        with zipfile.ZipFile(src, "w") as zf:
            zf.write(lc_csv, arcname="loans.csv")

    manifest = run(src, dirs)
    assert manifest["row_count"] == len(LC_ROWS)


def test_bom_is_stripped_from_first_column(dirs):
    src = dirs["landing"] / "bom.csv"
    text = "\ufeff" + "\n".join([LC_HEADER, *LC_ROWS])
    src.write_bytes(text.encode("utf-8"))

    manifest = run(src, dirs)
    assert manifest["columns"][0] == "id"


# ---- Idempotency ----------------------------------------------------------------
def test_unchanged_source_is_skipped(lc_csv, dirs):
    first = run(lc_csv, dirs)
    second = run(lc_csv, dirs)

    assert second["status"] == "skipped_unchanged"
    assert second["run_id"] == first["run_id"]
    statuses = [r["status"] for r in run_log(dirs)]
    assert statuses == ["success", "skipped_unchanged"]


def test_force_reingests(lc_csv, dirs):
    first = run(lc_csv, dirs)
    second = run(lc_csv, dirs, force=True)

    assert second["status"] == "success"
    assert second["run_id"] != first["run_id"]


# ---- Failure handling ----------------------------------------------------------
def test_missing_file_raises_and_is_logged(dirs):
    with pytest.raises(IngestionError, match="not found"):
        run(dirs["landing"] / "nope.csv", dirs)

    assert run_log(dirs)[-1]["status"] == "failed"
    assert not (dirs["raw"] / "loans.parquet").exists()


def test_missing_required_column_raises(dirs):
    src = dirs["landing"] / "bad.csv"
    src.write_text("id,loan_amnt\n1,1000\n")

    with pytest.raises(IngestionError, match="missing required column"):
        run(src, dirs)
    assert not (dirs["raw"] / "loans.parquet").exists()


def test_header_only_file_raises(dirs):
    src = dirs["landing"] / "empty.csv"
    src.write_text(LC_HEADER + "\n")

    with pytest.raises(IngestionError, match="no rows"):
        run(src, dirs)


def test_unsupported_extension_raises(dirs):
    src = dirs["landing"] / "loans.xlsx"
    src.write_bytes(b"not a csv")

    with pytest.raises(IngestionError, match="Unsupported"):
        run(src, dirs)


def test_row_count_mismatch_is_a_warning_not_an_error(lc_csv, dirs):
    manifest = run(lc_csv, dirs, expected_rows=331_865)

    assert manifest["status"] == "success"
    assert any("differs from expected" in w for w in manifest["warnings"])

def test_all_null_column_is_reported(dirs):
    src = dirs["landing"] / "nullcol.csv"
    header = LC_HEADER + ",member_id"
    rows = [row + "," for row in LC_ROWS]
    src.write_text("\n".join([header, *rows]) + "\n")

    manifest = run(src, dirs)
    assert any("member_id" in w for w in manifest["warnings"])


# ---- Download from URL (network replaced by a fake) ----------------------------
class FakeDownload:
    def __init__(self, data: bytes):
        self.data = data

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        yield self.data


def test_url_source_is_downloaded_once_and_reused(lc_csv, dirs, monkeypatch):
    from src.ingestion import lendingclub

    calls = []

    def fake_get(url, stream, timeout):
        calls.append(url)
        return FakeDownload(lc_csv.read_bytes())

    monkeypatch.setattr(lendingclub.requests, "get", fake_get)
    url = "https://example.org/files/accepted.csv"

    first = run(url, dirs)
    second = run(url, dirs)

    assert first["row_count"] == len(LC_ROWS)
    assert first["download_url"] == url
    assert (dirs["landing"] / "accepted.csv").exists()
    assert second["status"] == "skipped_unchanged"
    assert len(calls) == 1, "second run must reuse the downloaded file"