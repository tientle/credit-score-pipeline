"""Run the SQL summaries and write dashboard CSV files.

Requires the database loaded by ``python -m src.storage.load``.
Run with ``python -m src.modeling.analyze``.
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path

import polars as pl

from src.ingestion import config
from src.storage.load import connect

logger = logging.getLogger(__name__)

SQL_DIR = config.PROJECT_ROOT / "sql" / "analysis"
SUMMARY_QUERIES = (
    "default_rate_by_fico",
    "default_rate_by_grade",
    "interest_vs_default",
    "overlooked_segments",
)


def sql_statements(script: str) -> list[str]:
    """Split a script on semicolons. Comments in these files contain none."""
    return [part.strip() for part in script.split(";") if part.strip()]


def rows_to_frame(columns: list[str], rows: list[tuple]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame({column: [] for column in columns})
    return pl.DataFrame({column: [row[index] for row in rows] for index, column in enumerate(columns)})


def analyze(*, output_dir: Path | None = None) -> dict:
    """Apply analysis indexes, then export one CSV per summary query."""
    destination = Path(output_dir or config.DATA_DIR / "analysis")
    destination.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    with connect() as connection:
        with connection.cursor() as cur:
            for statement in sql_statements((SQL_DIR / "indexes.sql").read_text(encoding="utf-8")):
                cur.execute(statement)
            for name in SUMMARY_QUERIES:
                statements = sql_statements((SQL_DIR / f"{name}.sql").read_text(encoding="utf-8"))
                cur.execute(statements[-1])
                columns = [desc.name for desc in cur.description]
                rows = cur.fetchall()
                path = destination / f"{name}.csv"
                rows_to_frame(columns, rows).write_csv(path)
                counts[name] = len(rows)
                logger.info("Wrote %s (%d rows)", path, len(rows))
    return {"output_dir": str(destination), "rows": counts}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    analyze(output_dir=args.output_dir)


if __name__ == "__main__":
    main()
