from datetime import date

import numpy as np
import polars as pl
import pytest

from src.ingestion import config
from src.modeling.analyze import rows_to_frame, sql_statements
from src.modeling.population import (
    BAND_EDGES,
    BASELINE_FEATURES,
    ELIGIBLE_PREDICATE,
    EXPANDED_FEATURES,
    FICO_BANDS,
    FORBIDDEN_FEATURES,
    MIN_SEGMENT_LOANS,
    NUMERIC_FEATURES,
    chronological_split,
    eligible,
    fico_band,
    modeling_population,
)
from src.modeling.train import build_pipeline, evaluate, f1_threshold, model_frame

SQL_DIR = config.PROJECT_ROOT / "sql" / "analysis"
SUMMARY_SQL = (
    "default_rate_by_fico.sql",
    "default_rate_by_grade.sql",
    "interest_vs_default.sql",
    "overlooked_segments.sql",
)
FICO_SQL = (
    "WHEN fico_score < 660 THEN '<660'",
    "WHEN fico_score < 680 THEN '660-679'",
    "WHEN fico_score < 700 THEN '680-699'",
    "WHEN fico_score < 720 THEN '700-719'",
    "WHEN fico_score < 740 THEN '720-739'",
    "WHEN fico_score < 760 THEN '740-759'",
    "WHEN fico_score < 780 THEN '760-779'",
    "ELSE '780+'",
)


def loans(n_early: int, n_late: int) -> pl.DataFrame:
    """Resolved loans split across two issue months, with both outcomes in each."""
    n = n_early + n_late
    return pl.DataFrame({
        "loan_id": list(range(1, n + 1)),
        "issue_date": [date(2014, 1, 1)] * n_early + [date(2016, 6, 1)] * n_late,
        "default_flag": [index % 2 for index in range(n)],
        "fico_score": [660.0 + (index % 40) for index in range(n)],
        "loan_amount": [10000.0 + index for index in range(n)],
        "term_months": [36 if index % 2 == 0 else 60 for index in range(n)],
        "annual_income": [50000.0 + index * 100 for index in range(n)],
        "dti": [15.0 + (index % 5) for index in range(n)],
        "unemployment_rate": [5.0 + (index % 3) * 0.1 for index in range(n)],
        "emp_length": ["2 years" if index % 2 == 0 else None for index in range(n)],
        "home_ownership": ["RENT" if index % 2 == 0 else "MORTGAGE" for index in range(n)],
        "verification_status": ["Verified" if index % 2 == 0 else "Not Verified" for index in range(n)],
        "purpose": ["debt_consolidation" if index % 2 == 0 else "car" for index in range(n)],
        "application_type": ["Individual"] * n,
        "addr_state": ["NC" if index % 2 == 0 else "CA" for index in range(n)],
        "interest_rate": [12.0] * n,
        "grade": ["B"] * n,
        "sub_grade": ["B3"] * n,
        "loan_status": ["Charged Off" if index % 2 else "Fully Paid" for index in range(n)],
        "credit_policy_exception": [False] * n,
    })


def test_eligible_population_keeps_resolved_scored_loans_only():
    frame = pl.DataFrame({
        "loan_status": [
            "Fully Paid",
            "Charged Off",
            "Current",
            "Does not meet the credit policy. Status:Fully Paid",
            "Fully Paid",
        ],
        "default_flag": [0, 1, None, None, 0],
        "fico_score": [700.0, 680.0, 710.0, 690.0, None],
    })
    assert eligible(frame).height == 3
    scored = modeling_population(frame)
    assert scored.height == 2
    assert scored["default_flag"].to_list() == [0, 1]
    assert "Current" not in scored["loan_status"].to_list()


def test_fico_bands_match_sql_edges():
    scores = pl.DataFrame({"fico_score": [659.0, 660.0, 679.9, 680.0, 779.9, 780.0, None]})
    assert scores.select(fico_band().alias("band"))["band"].to_list() == [
        "<660", "660-679", "660-679", "680-699", "760-779", "780+", None,
    ]


def test_feature_lists_exclude_outcomes_and_lender_prices():
    for name in FORBIDDEN_FEATURES:
        assert name not in BASELINE_FEATURES
        assert name not in EXPANDED_FEATURES
    assert BASELINE_FEATURES == ["fico_score"]
    assert "loan_id" not in EXPANDED_FEATURES
    used = [column for _, _, columns in build_pipeline(EXPANDED_FEATURES).named_steps["prep"].transformers
            for column in columns]
    assert used == EXPANDED_FEATURES
    assert set(used).isdisjoint(FORBIDDEN_FEATURES)


def test_chronological_split_keeps_training_dates_earlier():
    train, test, cutoff = chronological_split(modeling_population(loans(39, 11)))
    assert cutoff == date(2016, 6, 1)
    assert train.height == 39
    assert test.height == 11
    assert train["issue_date"].max() < cutoff <= test["issue_date"].min()
    assert train["issue_date"].max() < test["issue_date"].min()


def test_imputer_is_fit_on_the_training_period_only():
    frame = loans(3, 2)
    incomes = [10.0, 20.0, None, 1000.0, 1000.0]
    frame = frame.with_columns(pl.Series("annual_income", incomes))
    train, test, _ = chronological_split(modeling_population(frame))
    pipeline = build_pipeline(EXPANDED_FEATURES)
    pipeline.fit(model_frame(train, EXPANDED_FEATURES), train["default_flag"].to_numpy())
    imputer = pipeline.named_steps["prep"].named_transformers_["numeric"].named_steps["imputer"]
    income_index = NUMERIC_FEATURES.index("annual_income")
    assert imputer.statistics_[income_index] == pytest.approx(15.0)
    combined = (
        pl.concat([train, test])
        .filter(pl.col("annual_income").is_not_null())
        .get_column("annual_income")
        .median()
    )
    assert imputer.statistics_[income_index] != pytest.approx(combined)


def test_f1_threshold_is_chosen_on_scores_and_keeps_ties_low():
    threshold = f1_threshold(np.array([0, 1]), np.array([0.0, 1.0]))
    assert threshold == pytest.approx(0.001)


def test_model_outputs_cover_both_models():
    metrics = evaluate(loans(39, 11))
    assert metrics["population"]["cutoff"] == "2016-06-01"
    assert metrics["population"]["train"] == 39
    assert metrics["population"]["test"] == 11
    assert metrics["features"]["baseline"] == ["fico_score"]
    assert set(metrics["excluded_as_lender_decisions"]).isdisjoint(metrics["features"]["expanded"])
    for name in ("baseline", "expanded"):
        item = metrics[name]
        assert 0.0 <= item["roc_auc"] <= 1.0
        assert 0.0 <= item["precision"] <= 1.0
        assert 0.0 <= item["recall"] <= 1.0
        assert len(item["confusion_matrix"]) == 2
        assert [len(row) for row in item["confusion_matrix"]] == [2, 2]
        assert sum(sum(row) for row in item["confusion_matrix"]) == 11


def test_sql_files_repeat_the_population_contract():
    for name in SUMMARY_SQL:
        text = " ".join((SQL_DIR / name).read_text(encoding="utf-8").split())
        assert ELIGIBLE_PREDICATE in text
        assert str(MIN_SEGMENT_LOANS) in text
        for label, _, _ in FICO_BANDS:
            assert label in text
        for edge in BAND_EDGES:
            assert str(edge) in text
    for name in ("default_rate_by_fico.sql", "overlooked_segments.sql"):
        text = " ".join((SQL_DIR / name).read_text(encoding="utf-8").split())
        for fragment in FICO_SQL:
            assert fragment in text
    statements = sql_statements((SQL_DIR / "indexes.sql").read_text(encoding="utf-8"))
    assert len(statements) == 2
    assert all("CREATE INDEX IF NOT EXISTS" in statement for statement in statements)


def test_query_export_keeps_column_order():
    frame = rows_to_frame(["grade", "loans"], [("A", 3), ("B", 1)])
    assert frame.columns == ["grade", "loans"]
    assert frame["loans"].to_list() == [3, 1]
