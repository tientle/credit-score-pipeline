"""Eligible loans, model inputs, and the chronological split.

The SQL summaries in sql/analysis repeat these rules. Tests fail if the
feature lists or the SQL text drift away from this module.
"""
from __future__ import annotations

import math
from datetime import date, datetime

import polars as pl

# Fully Paid = 0 and Charged Off or Default = 1. Every other status is null
# and stays out, including current, late, grace-period, and credit-policy loans.
ELIGIBLE_PREDICATE = "default_flag IS NOT NULL"

# Open on the right, except the top band. 660 belongs to 660-679. 780 belongs to 780+.
FICO_BANDS: list[tuple[str, int | None, int | None]] = [
    ("<660", None, 660),
    ("660-679", 660, 680),
    ("680-699", 680, 700),
    ("700-719", 700, 720),
    ("720-739", 720, 740),
    ("740-759", 740, 760),
    ("760-779", 760, 780),
    ("780+", 780, None),
]
BAND_EDGES = [660, 680, 700, 720, 740, 760, 780]

# A cell inside one FICO band. Compared with that band, not with the whole portfolio.
MIN_SEGMENT_LOANS = 1000
INTEREST_RATE_GAP = 1.0

# Share of eligible loans placed in the earlier period. The cutoff is the first
# day of the issue month that contains the loan at this cumulative share.
TRAIN_FRACTION = 0.8

BASELINE_FEATURES = ["fico_score"]
NUMERIC_FEATURES = [
    "fico_score",
    "loan_amount",
    "term_months",
    "annual_income",
    "dti",
    "unemployment_rate",
]
CATEGORICAL_FEATURES = [
    "emp_length",
    "home_ownership",
    "verification_status",
    "purpose",
    "application_type",
    "addr_state",
]
EXPANDED_FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES

# Lender pricing and outcomes. Present for SQL analysis, never as model inputs.
FORBIDDEN_FEATURES = [
    "interest_rate",
    "grade",
    "sub_grade",
    "loan_status",
    "default_flag",
    "credit_policy_exception",
]
EXCLUDED_LENDER_DECISIONS = ["grade", "sub_grade", "interest_rate"]


def eligible(frame: pl.DataFrame) -> pl.DataFrame:
    """Resolved outcomes only. A null default flag is not treated as repayment."""
    return frame.filter(pl.col("default_flag").is_not_null())


def modeling_population(frame: pl.DataFrame) -> pl.DataFrame:
    """Eligible loans that have the baseline score. Both models use this set."""
    return eligible(frame).filter(pl.col("fico_score").is_not_null())


def fico_band() -> pl.Expr:
    """Same edges as the CASE expression in sql/analysis."""
    score = pl.col("fico_score")
    expr = pl.when(score.is_null()).then(pl.lit(None, dtype=pl.String))
    for label, low, high in FICO_BANDS:
        if low is None:
            condition = score < high
        elif high is None:
            condition = score >= low
        else:
            condition = (score >= low) & (score < high)
        expr = expr.when(condition).then(pl.lit(label))
    return expr.otherwise(pl.lit(None, dtype=pl.String))


def _as_date(value: date | datetime) -> date:
    if isinstance(value, datetime):
        return value.date()
    return value


def chronological_cutoff(issue_dates: pl.Series) -> date:
    """First day of the issue month in which the cumulative count reaches 80%."""
    # Series.drop_nulls() returns None in the installed Polars, so drop nulls
    # through a one-column frame.
    dates = (
        pl.DataFrame({"issue_date": issue_dates})
        .drop_nulls()
        .get_column("issue_date")
        .sort()
    )
    if dates.len() < 2:
        raise ValueError("Need at least two dated loans to form a chronological split")
    position = math.ceil(TRAIN_FRACTION * dates.len()) - 1
    reached = _as_date(dates[position])
    return date(reached.year, reached.month, 1)


def chronological_split(frame: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame, date]:
    """Train on issue dates before the cutoff month. Test on that month and later."""
    cutoff = chronological_cutoff(frame.get_column("issue_date"))
    issued = pl.col("issue_date").cast(pl.Date)
    train = frame.filter(issued < cutoff)
    test = frame.filter(issued >= cutoff)
    if train.height == 0 or test.height == 0:
        raise ValueError(
            f"Chronological cutoff {cutoff.isoformat()} leaves an empty train or test set"
        )
    return train, test, cutoff
