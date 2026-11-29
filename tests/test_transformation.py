from datetime import date
import json

import polars as pl
import pytest

from src.transformation.pipeline import clean_loans, clean_economy, join_economy, transform


def loan(**overrides):
    return {"id": "1.0", "loan_amnt": "10,000", "term": " 36 months",
            "int_rate": "13.56%", "grade": "B", "sub_grade": "B3",
            "annual_inc": "65000", "dti": "18.5", "fico_range_low": "675.0",
            "fico_range_high": "679.0", "issue_d": "Jan-2016",
            "loan_status": "Fully Paid", **overrides}


def fred(rows=None):
    return pl.DataFrame(rows or [
        {"series_id": "UNRATE", "observation_date": "2015-11-01", "value": "5.0"},
        {"series_id": "UNRATE", "observation_date": "2015-12-01", "value": "4.9"},
        {"series_id": "UNRATE", "observation_date": "2016-01-01", "value": "4.8"},
    ]).lazy()


def test_cleaning_and_quality():
    loans, quality = clean_loans(pl.DataFrame([
        loan(), loan(), loan(id="summary", loan_amnt=None),
        loan(id="2", annual_inc="-3", fico_range_low="900", int_rate="NaN"),
        loan(id="3", issue_d="bad"), loan(id="4.5"),
    ]).lazy())
    first = loans.row(0, named=True)
    assert first["issue_date"] == date(2016, 1, 1)
    assert (first["fico_score"], first["loan_amount"], first["term_months"], first["interest_rate"]) == (677, 10000, 36, 13.56)
    assert quality["rejected_rows"] == 3
    assert quality["exact_duplicates_removed"] == 1
    second = loans.row(1, named=True)
    assert second["annual_income"] is None and second["fico_score"] is None
    assert second["interest_rate"] is None


@pytest.mark.parametrize("status,target", [("Fully Paid", 0), ("Charged Off", 1), ("Default", 1),
    ("Current", None), ("Late (31-120 days)", None), ("In Grace Period", None),
    ("Does not meet the credit policy. Status:Fully Paid", None), (None, None)])
def test_outcomes(status, target):
    loans, _ = clean_loans(pl.DataFrame([loan(loan_status=status)]).lazy())
    assert loans["default_flag"].item() == target


def test_conflicting_ids_and_missing_columns_fail():
    with pytest.raises(ValueError, match="Conflicting duplicate"):
        clean_loans(pl.DataFrame([loan(), loan(annual_inc="1")]).lazy())
    with pytest.raises(ValueError, match="Missing LendingClub"):
        clean_loans(pl.DataFrame({"id": ["1"]}).lazy())


def test_join_uses_two_month_lag_and_preserves_missing_months():
    loans, _ = clean_loans(pl.DataFrame([loan(), loan(id="2", issue_d="Mar-2016"),
                                        loan(id="3", issue_d="Feb-2016")]).lazy())
    economy = clean_economy(fred([
        {"series_id": "UNRATE", "observation_date": "2015-11-01", "value": "5.0"},
        {"series_id": "UNRATE", "observation_date": "2016-01-01", "value": "."},
        {"series_id": "CAUR", "observation_date": "2015-11-01", "value": "9"},
    ]))
    joined = join_economy(loans, economy)
    assert joined.height == 3
    assert joined["unemployment_rate"].to_list() == [5.0, None, None]
    assert joined["economic_data_missing"].to_list() == [False, True, True]
    assert joined["economic_observation_date"][0] == date(2015, 11, 1)


def test_fred_conflicts_fail():
    with pytest.raises(ValueError, match="Conflicting duplicate"):
        clean_economy(fred([
            {"series_id": "UNRATE", "observation_date": "2015-11-01", "value": "5"},
            {"series_id": "UNRATE", "observation_date": "2015-11-01", "value": "6"},
        ]))


def publish_fixture(tmp_path):
    raw = tmp_path / "raw"
    (raw / "lendingclub").mkdir(parents=True)
    (raw / "fred").mkdir()
    pl.DataFrame([loan(), loan(id="2", loan_status="Current")]).write_parquet(raw / "lendingclub/loans.parquet")
    fred().collect().write_parquet(raw / "fred/unemployment.parquet")
    return transform(raw_dir=raw, clean_dir=tmp_path / "clean")


def test_publish_contract_and_failed_run_preserves_latest(tmp_path):
    manifest = publish_fixture(tmp_path)
    features = pl.read_parquet(manifest["outputs"]["loan_features"]["path"])
    assert not {"default_flag", "loan_status", "total_pymnt"} & set(features.columns)
    latest = tmp_path / "clean/latest.json"
    assert json.loads(latest.read_text())["run_id"] == manifest["run_id"]
    pl.DataFrame([loan(issue_d="bad")]).write_parquet(tmp_path / "raw/lendingclub/loans.parquet")
    with pytest.raises(ValueError, match="No valid loans"):
        transform(raw_dir=tmp_path / "raw", clean_dir=tmp_path / "clean")
    assert json.loads(latest.read_text())["run_id"] == manifest["run_id"]
