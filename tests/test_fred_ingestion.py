"""Tests for FRED ingestion. Network calls are replaced by fakes (no internet needed)."""

from __future__ import annotations

import json
import os

import polars as pl
import pytest
import requests

from src.ingestion import fred
from src.ingestion.fred import build_url, fetch_csv, ingest_fred, parse_fred_csv
from src.ingestion.utils import IngestionError
from tests.conftest import fred_csv


def run(dirs, series=("UNRATE",), fetcher=None, **kwargs):
    return ingest_fred(
        list(series),
        start_date="2015-01-01",
        landing_dir=dirs["landing"],
        raw_dir=dirs["raw"],
        metadata_dir=dirs["metadata"],
        fetcher=fetcher or (lambda url: fred_csv(url.split("id=")[1].split("&")[0])),
        **kwargs,
    )


# ---- URL + parsing --------------------------------------------------------------------
def test_build_url_contains_parameters():
    url = build_url("UNRATE", "2010-01-01", "2020-12-01")
    assert url.startswith("https://fred.stlouisfed.org/graph/fredgraph.csv?")
    assert "id=UNRATE" in url and "cosd=2010-01-01" in url and "coed=2020-12-01" in url


@pytest.mark.parametrize("date_header", ["observation_date", "DATE"])
def test_parse_accepts_old_and_new_headers(date_header):
    rows = parse_fred_csv(fred_csv(date_header=date_header), "UNRATE")
    assert len(rows) == 4
    assert rows[0] == {"series_id": "UNRATE", "observation_date": "2015-01-01", "value": "5.7"}
    assert rows[2]["value"] == "."  # missing marker preserved for the cleaning step


@pytest.mark.parametrize(
    "text, match",
    [
        ("<html><body>Service unavailable</body></html>", "Unexpected FRED header"),
        ("observation_date,CAUR\n2015-01-01,6.0\n", "Expected series UNRATE"),
        ("observation_date,UNRATE\n01/2015,5.7\n", "invalid date"),
        ("observation_date,UNRATE\n2015-01-01,abc\n", "non-numeric"),
        ("observation_date,UNRATE\n", "no observations"),
        ("", "empty"),
    ],
)
def test_parse_rejects_bad_responses(text, match):
    with pytest.raises(IngestionError, match=match):
        parse_fred_csv(text, "UNRATE")

def test_parse_accepts_empty_value_as_missing():
    # Real case: UNRATE 2025-10 is empty (2025 government shutdown).
    text = (
        "observation_date,UNRATE\n"
        "2025-09-01,4.4\n"
        "2025-10-01,\n"
        "2025-11-01,4.6\n"
    )
    rows = parse_fred_csv(text, "UNRATE")
    assert len(rows) == 3
    assert rows[1]["value"] == ""


# ---- Retry logic ------------------------------------------------------------------------
class FakeResponse:
    def __init__(self, status_code=200, text=""):
        self.status_code, self.text = status_code, text


class FakeSession:
    def __init__(self, outcomes):
        self.outcomes, self.calls = list(outcomes), 0

    def get(self, url, timeout):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(fred.time, "sleep", lambda s: None)


def test_fetch_retries_transient_errors_then_succeeds():
    session = FakeSession([
        requests.ConnectionError("boom"),
        FakeResponse(503),
        FakeResponse(200, fred_csv()),
    ])
    assert fetch_csv("http://x", session=session, retries=3) == fred_csv()
    assert session.calls == 3


def test_fetch_does_not_retry_client_errors():
    session = FakeSession([FakeResponse(404), FakeResponse(200, fred_csv())])
    with pytest.raises(IngestionError, match="HTTP 404"):
        fetch_csv("http://x", session=session, retries=3)
    assert session.calls == 1


def test_fetch_gives_up_after_max_retries():
    session = FakeSession([requests.Timeout("slow")] * 3)
    with pytest.raises(IngestionError, match="after 3 attempts"):
        fetch_csv("http://x", session=session, retries=3)


# ---- End-to-end (with fake network) -------------------------------------------------
def test_ingest_writes_parquet_landing_and_manifest(dirs):
    manifest = run(dirs, series=("UNRATE", "CAUR"))

    df = pl.read_parquet(dirs["raw"] / "unemployment.parquet")
    assert df.columns == ["series_id", "observation_date", "value"]
    assert df.height == 8
    assert set(df["series_id"].to_list()) == {"UNRATE", "CAUR"}
    assert (dirs["landing"] / "UNRATE.csv").exists() and (dirs["landing"] / "CAUR.csv").exists()

    saved = json.loads((dirs["raw"] / "unemployment.manifest.json").read_text())
    assert saved["status"] == "success" and manifest["run_id"] == saved["run_id"]
    unrate = next(s for s in saved["series"] if s["series_id"] == "UNRATE")
    assert unrate["missing_values"] == 1
    assert "cosd=2015-01-01" in unrate["source_url"]


def test_one_failing_series_writes_nothing(dirs):
    def fetcher(url):
        if "CAUR" in url:
            raise IngestionError("FRED returned HTTP 404")
        return fred_csv()

    with pytest.raises(IngestionError):
        run(dirs, series=("UNRATE", "CAUR"), fetcher=fetcher)
    assert not (dirs["raw"] / "unemployment.parquet").exists()
    assert not (dirs["landing"] / "UNRATE.csv").exists()
    log = (dirs["metadata"] / "ingestion_runs.jsonl").read_text().splitlines()
    assert json.loads(log[-1])["status"] == "failed"


def test_invalid_start_date_rejected(dirs):
    with pytest.raises(IngestionError, match="YYYY-MM-DD"):
        ingest_fred(["UNRATE"], start_date="2015/01/01", landing_dir=dirs["landing"],
                    raw_dir=dirs["raw"], metadata_dir=dirs["metadata"], fetcher=lambda u: fred_csv())


# ---- Optional live check ---------------------------------------------------------------
@pytest.mark.integration
@pytest.mark.skipif(os.getenv("RUN_INTEGRATION") != "1", reason="set RUN_INTEGRATION=1 to hit real FRED")
def test_live_fred_unrate(dirs):
    manifest = ingest_fred(["UNRATE"], start_date="2015-01-01", landing_dir=dirs["landing"],
                           raw_dir=dirs["raw"], metadata_dir=dirs["metadata"])
    assert manifest["row_count"] > 100