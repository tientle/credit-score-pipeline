"""Polars cleaning and conservative monthly economic join.

Run with ``python -m src.transformation.pipeline`` after both ingestions.
Each run publishes immutable files, then atomically updates latest.json.
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path

import polars as pl

from src.ingestion import config
from src.ingestion.utils import (git_commit, new_run_id, sha256_file,
                                 utc_now_iso, write_json_atomic)

REQUIRED = ["id", "loan_amnt", "term", "int_rate", "grade", "sub_grade",
            "annual_inc", "dti", "fico_range_low", "fico_range_high",
            "issue_d", "loan_status"]
OPTIONAL = ["emp_length", "home_ownership", "verification_status", "purpose",
            "addr_state", "application_type"]
LOAN_COLUMNS = ["loan_id", "issue_date", "loan_amount", "term_months",
                "interest_rate", "grade", "sub_grade", "annual_income", "dti",
                "fico_low", "fico_high", "fico_score", "loan_status", "default_flag",
                "credit_policy_exception", *OPTIONAL]
FEATURE_COLUMNS = [c for c in LOAN_COLUMNS
                   if c not in {"loan_status", "default_flag", "credit_policy_exception"}]
logger = logging.getLogger(__name__)


def text(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.String).str.strip_chars().replace("", None)


def number(column: str) -> pl.Expr:
    value = text(column).str.replace_all(",", "").str.strip_suffix("%").cast(pl.Float64, strict=False)
    return pl.when(value.is_finite()).then(value).otherwise(None)


def bounded(value: pl.Expr, low: float, high: float) -> pl.Expr:
    return pl.when(value.is_between(low, high)).then(value).otherwise(None)


def integer(column: str) -> pl.Expr:
    value = number(column)
    return pl.when(value == value.floor()).then(value.cast(pl.Int64, strict=False)).otherwise(None)


def profile(raw: pl.LazyFrame) -> dict:
    """Aggregate the raw input without materializing its 151 string columns."""
    columns = raw.collect_schema().names()
    missing = raw.select([text(c).is_null().sum().alias(c) for c in columns]).collect().row(0, named=True)
    return {"rows": raw.select(pl.len()).collect().item(), "missing": missing,
            "raw_schema": {c: str(t) for c, t in raw.collect_schema().items()}}


def clean_loans(raw: pl.LazyFrame) -> tuple[pl.DataFrame, dict]:
    columns = raw.collect_schema().names()
    if missing := set(REQUIRED) - set(columns):
        raise ValueError(f"Missing LendingClub columns: {sorted(missing)}")
    report = profile(raw)
    # Exact source duplicates can be removed; differing records for one ID fail.
    selected = raw.select([*REQUIRED, *[c for c in OPTIONAL if c in columns]])
    for column in OPTIONAL:
        if column not in columns:
            selected = selected.with_columns(pl.lit(None, dtype=pl.String).alias(column))
    df = selected.select(
        integer("id").alias("loan_id"),
        text("issue_d").str.to_date("%b-%Y", strict=False).alias("issue_date"),
        bounded(number("loan_amnt"), 0.01, 1e9).alias("loan_amount"),
        bounded(text("term").str.extract(r"^(36|60) months$", 1).cast(pl.Int16, strict=False), 36, 60).cast(pl.Int16).alias("term_months"),
        bounded(number("int_rate"), 0, 100).alias("interest_rate"),
        pl.when(text("grade").is_in(list("ABCDEFG"))).then(text("grade")).otherwise(None).alias("grade"),
        pl.when(text("sub_grade").str.contains(r"^[A-G][1-5]$")).then(text("sub_grade")).otherwise(None).alias("sub_grade"),
        bounded(number("annual_inc"), 0, 1e12).alias("annual_income"),
        bounded(number("dti"), 0, 1e6).alias("dti"),
        bounded(integer("fico_range_low"), 300, 850).cast(pl.Int16).alias("fico_low"),
        bounded(integer("fico_range_high"), 300, 850).cast(pl.Int16).alias("fico_high"),
        text("loan_status").alias("loan_status"),
        *[text(c).alias(c) for c in OPTIONAL],
    ).collect(engine="streaming")
    source_fields = {"loan_id": "id", "issue_date": "issue_d", "loan_amount": "loan_amnt",
                     "term_months": "term", "interest_rate": "int_rate", "grade": "grade",
                     "sub_grade": "sub_grade", "annual_income": "annual_inc", "dti": "dti",
                     "fico_low": "fico_range_low", "fico_high": "fico_range_high"}
    report["invalid_or_out_of_range_values"] = {
        output: max(0, df[output].null_count() - report["missing"][source])
        for output, source in source_fields.items()
    }
    report["rejection_reasons"] = {
        "invalid_id": df.filter(pl.col("loan_id").is_null() | (pl.col("loan_id") <= 0)).height,
        "invalid_issue_date": df["issue_date"].null_count(),
        "invalid_loan_amount": df["loan_amount"].null_count(),
    }
    invalid = pl.any_horizontal(pl.col("loan_id").is_null(), pl.col("loan_id") <= 0,
                                pl.col("issue_date").is_null(), pl.col("loan_amount").is_null())
    report["rejected_rows"] = df.filter(invalid).height
    df = df.filter(~invalid)
    original_count = df.height
    df = df.unique(maintain_order=True)
    report["exact_duplicates_removed"] = original_count - df.height
    if df["loan_id"].n_unique() != df.height:
        raise ValueError("Conflicting duplicate loan IDs; resolve source records before publishing")
    reversed_fico = pl.col("fico_low") > pl.col("fico_high")
    df = df.with_columns(
        pl.when(reversed_fico).then(None).otherwise(pl.col("fico_low")).alias("fico_low"),
        pl.when(reversed_fico).then(None).otherwise(pl.col("fico_high")).alias("fico_high"),
    ).with_columns(
        ((pl.col("fico_low") + pl.col("fico_high")) / 2).alias("fico_score"),
        pl.when(pl.col("loan_status") == "Fully Paid").then(pl.lit(0, dtype=pl.Int16))
        .when(pl.col("loan_status").is_in(["Charged Off", "Default"]))
        .then(pl.lit(1, dtype=pl.Int16)).otherwise(None).alias("default_flag"),
        pl.col("loan_status").str.starts_with("Does not meet the credit policy.")
        .fill_null(False).alias("credit_policy_exception"),
    ).select(LOAN_COLUMNS).sort("loan_id")
    report.update({"clean_rows": df.height, "clean_null_counts": df.null_count().row(0, named=True),
                   "status_counts": df.group_by("loan_status").len().sort("loan_status").to_dicts(),
                   "missing_optional_columns": sorted(set(OPTIONAL) - set(columns))})
    if not df.height:
        raise ValueError("No valid loans remain after cleaning")
    return df, report


def clean_economy(raw: pl.LazyFrame) -> pl.DataFrame:
    if missing := {"series_id", "observation_date", "value"} - set(raw.collect_schema().names()):
        raise ValueError(f"Missing FRED columns: {sorted(missing)}")
    df = raw.filter(text("series_id") == "UNRATE").select(
        text("series_id").alias("series_id"),
        text("observation_date").str.to_date("%Y-%m-%d", strict=False).alias("observation_date"),
        bounded(number("value"), 0, 100).alias("unemployment_rate"),
    ).collect().unique()
    if not df.height or df["observation_date"].null_count():
        raise ValueError("UNRATE is empty or contains invalid dates")
    if df.filter(pl.col("observation_date").dt.day() != 1).height:
        raise ValueError("Expected monthly FRED observations on the first day")
    if df["observation_date"].n_unique() != df.height:
        raise ValueError("Conflicting duplicate FRED observations")
    return df.sort("observation_date")


def join_economy(loans: pl.DataFrame, economy: pl.DataFrame) -> pl.DataFrame:
    # Exact month join: missing months remain null; never backfill future data.
    return loans.with_columns(
        pl.col("issue_date").dt.offset_by("-2mo").alias("economic_observation_date")
    ).join(economy, left_on="economic_observation_date", right_on="observation_date",
           how="left", validate="m:1").with_columns(
        pl.col("unemployment_rate").is_null().alias("economic_data_missing")
    )


def transform(*, raw_dir: Path | None = None, clean_dir: Path | None = None) -> dict:
    raw_dir = Path(raw_dir or config.RAW_DIR)
    clean_dir = Path(clean_dir or config.DATA_DIR / "clean")
    run_id = new_run_id()
    inputs = {"loans": raw_dir / "lendingclub/loans.parquet",
              "economy": raw_dir / "fred/unemployment.parquet"}
    logger.info("Transformation %s started", run_id)
    loans, report = clean_loans(pl.scan_parquet(inputs["loans"]))
    economy = clean_economy(pl.scan_parquet(inputs["economy"]))
    enriched = join_economy(loans, economy)
    report["economic_data_missing"] = enriched["economic_data_missing"].sum()
    # Outcomes live separately so the model input cannot accidentally include them.
    features = enriched.select([*FEATURE_COLUMNS, "economic_observation_date", "series_id",
                                "unemployment_rate", "economic_data_missing"])
    run_dir = clean_dir / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    outputs = {}
    for name, df in {"loans": loans, "economy": economy, "loan_features": features}.items():
        path = run_dir / f"{name}.parquet"
        df.write_parquet(path, compression="zstd")
        outputs[name] = {"path": str(path.resolve()), "sha256": sha256_file(path),
                         "rows": df.height, "schema": {c: str(t) for c, t in df.schema.items()}}
    write_json_atomic(report, run_dir / "quality_report.json")
    manifest = {"run_id": run_id, "finished_at": utc_now_iso(), "git_commit": git_commit(),
                "economic_lag_months": 2,
                "inputs": {k: {"path": str(v.resolve()), "sha256": sha256_file(v)} for k, v in inputs.items()},
                "outputs": outputs, "quality_report": str((run_dir / "quality_report.json").resolve())}
    write_json_atomic(manifest, run_dir / "manifest.json")
    write_json_atomic(manifest, clean_dir / "latest.json")
    logger.info("Published %s: %d loans; %d missing economic values", run_id,
                loans.height, report["economic_data_missing"])
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", type=Path)
    parser.add_argument("--clean-dir", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    transform(raw_dir=args.raw_dir, clean_dir=args.clean_dir)


if __name__ == "__main__":
    main()
