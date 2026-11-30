"""Train the FICO baseline and the expanded logistic model.

Both models share one chronological split. Preprocessing is fit on the
training period only. Run with ``python -m src.modeling.train`` after
``python -m src.transformation.pipeline``.
"""
from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import confusion_matrix, f1_score, precision_score, recall_score, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from src.ingestion import config
from src.ingestion.utils import git_commit, write_json_atomic
from src.modeling.population import (
    BASELINE_FEATURES,
    CATEGORICAL_FEATURES,
    EXCLUDED_LENDER_DECISIONS,
    EXPANDED_FEATURES,
    NUMERIC_FEATURES,
    chronological_split,
    modeling_population,
)

logger = logging.getLogger(__name__)

LABEL_COLUMNS = ["loan_id", "loan_status", "default_flag", "credit_policy_exception"]
# Thresholds are chosen on the training period. A fixed grid keeps the choice reproducible.
THRESHOLD_GRID = np.linspace(0.0, 1.0, 1001)


def join_labels(features: pl.DataFrame, loans: pl.DataFrame) -> pl.DataFrame:
    """Attach outcomes to the feature file. The feature file does not carry them."""
    return features.join(loans.select(LABEL_COLUMNS), on="loan_id", how="inner")


def build_pipeline(columns: list[str]) -> Pipeline:
    """Median-scale numeric fields and one-hot categories. Fit this on train only."""
    numeric = [column for column in columns if column in NUMERIC_FEATURES]
    categorical = [column for column in columns if column in CATEGORICAL_FEATURES]
    transformers = []
    if numeric:
        transformers.append((
            "numeric",
            Pipeline([
                ("imputer", SimpleImputer(strategy="median")),
                ("scaler", StandardScaler()),
            ]),
            numeric,
        ))
    if categorical:
        transformers.append((
            "categorical",
            Pipeline([
                ("imputer", SimpleImputer(strategy="constant", fill_value="Missing")),
                ("encoder", OneHotEncoder(handle_unknown="ignore", sparse_output=False)),
            ]),
            categorical,
        ))
    return Pipeline([
        ("prep", ColumnTransformer(transformers)),
        ("model", LogisticRegression(class_weight="balanced", max_iter=1000, solver="lbfgs")),
    ])


def model_frame(frame: pl.DataFrame, columns: list[str]):
    """Pandas frame for scikit-learn. Categorical nulls stay missing for the imputer."""
    # to_dict avoids a pyarrow dependency that DataFrame.to_pandas() requires.
    pdf = pd.DataFrame(frame.select(columns).to_dict(as_series=False))
    for column in columns:
        if column in CATEGORICAL_FEATURES:
            pdf[column] = pdf[column].astype(object).where(pdf[column].notna(), None)
    return pdf


def f1_threshold(y_true: np.ndarray, proba: np.ndarray) -> float:
    """Threshold in [0, 1] with the highest training F1. Ties keep the lower threshold."""
    best_threshold = 0.5
    best_f1 = -1.0
    for threshold in THRESHOLD_GRID:
        score = f1_score(y_true, proba >= threshold, zero_division=0)
        if score > best_f1:
            best_f1 = float(score)
            best_threshold = float(threshold)
    return best_threshold


def classification_metrics(y_true: np.ndarray, proba: np.ndarray, threshold: float) -> dict:
    predicted = (proba >= threshold).astype(int)
    matrix = confusion_matrix(y_true, predicted, labels=[0, 1])
    return {
        "roc_auc": float(roc_auc_score(y_true, proba)),
        "precision": float(precision_score(y_true, predicted, zero_division=0)),
        "recall": float(recall_score(y_true, predicted, zero_division=0)),
        "threshold": float(threshold),
        "confusion_matrix": matrix.astype(int).tolist(),
    }


def positive_probabilities(pipeline: Pipeline, features) -> np.ndarray:
    classes = list(pipeline.named_steps["model"].classes_)
    if 1 not in classes:
        raise ValueError("The fitted model has no default class")
    return pipeline.predict_proba(features)[:, classes.index(1)]


def fit_and_score(train: pl.DataFrame, test: pl.DataFrame, columns: list[str]) -> dict:
    pipeline = build_pipeline(columns)
    train_x = model_frame(train, columns)
    test_x = model_frame(test, columns)
    y_train = train.get_column("default_flag").to_numpy()
    y_test = test.get_column("default_flag").to_numpy()
    pipeline.fit(train_x, y_train)
    threshold = f1_threshold(y_train, positive_probabilities(pipeline, train_x))
    return classification_metrics(y_test, positive_probabilities(pipeline, test_x), threshold)


def _rate(frame: pl.DataFrame) -> float:
    return float(frame.get_column("default_flag").mean())


def evaluate(frame: pl.DataFrame) -> dict:
    """Score both models on the shared eligible population and chronological split."""
    population = modeling_population(frame)
    train, test, cutoff = chronological_split(population)
    if train.get_column("default_flag").n_unique() < 2 or test.get_column("default_flag").n_unique() < 2:
        raise ValueError("Train and test each need both repayment outcomes")
    return {
        "population": {
            "eligible": population.height,
            "train": train.height,
            "test": test.height,
            "cutoff": cutoff.isoformat(),
            "positive_rate_train": _rate(train),
            "positive_rate_test": _rate(test),
        },
        "baseline": fit_and_score(train, test, BASELINE_FEATURES),
        "expanded": fit_and_score(train, test, EXPANDED_FEATURES),
        "features": {
            "baseline": list(BASELINE_FEATURES),
            "expanded": list(EXPANDED_FEATURES),
        },
        "excluded_as_lender_decisions": list(EXCLUDED_LENDER_DECISIONS),
    }


def metrics_table(metrics: dict) -> pl.DataFrame:
    rows = []
    for name in ("baseline", "expanded"):
        item = metrics[name]
        (tn, fp), (fn, tp) = item["confusion_matrix"]
        rows.append({
            "model": name,
            "roc_auc": item["roc_auc"],
            "precision": item["precision"],
            "recall": item["recall"],
            "threshold": item["threshold"],
            "tn": tn,
            "fp": fp,
            "fn": fn,
            "tp": tp,
        })
    return pl.DataFrame(rows)


def train(*, manifest_path: Path | None = None, output_dir: Path | None = None) -> dict:
    """Read the published clean run, fit both models, and write the result files."""
    path = Path(manifest_path or config.DATA_DIR / "clean" / "latest.json")
    manifest = json.loads(path.read_text(encoding="utf-8"))
    loans = pl.read_parquet(manifest["outputs"]["loans"]["path"])
    features = pl.read_parquet(manifest["outputs"]["loan_features"]["path"])
    metrics = evaluate(join_labels(features, loans))
    metrics["source"] = {
        "run_id": manifest.get("run_id"),
        "git_commit": git_commit(),
        "loans_sha256": manifest["outputs"]["loans"]["sha256"],
        "loan_features_sha256": manifest["outputs"]["loan_features"]["sha256"],
    }
    destination = Path(output_dir or config.DATA_DIR / "analysis")
    destination.mkdir(parents=True, exist_ok=True)
    write_json_atomic(metrics, destination / "model_metrics.json")
    metrics_table(metrics).write_csv(destination / "model_metrics.csv")
    write_json_atomic(metrics["population"], destination / "split.json")
    logger.info(
        "Trained on %d loans, tested on %d issued on or after %s",
        metrics["population"]["train"],
        metrics["population"]["test"],
        metrics["population"]["cutoff"],
    )
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    train(manifest_path=args.manifest, output_dir=args.output_dir)


if __name__ == "__main__":
    main()
