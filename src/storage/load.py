"""Bulk upsert a published clean run: python -m src.storage.load.

All schema, run metadata and data changes commit together. No database or
credentials are created by this module; use the database provisioned by Person 4.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path

import polars as pl
import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from src.ingestion import config
from src.ingestion.utils import sha256_file
from src.transformation.pipeline import LOAN_COLUMNS

ECONOMY_COLUMNS = ["series_id", "observation_date", "unemployment_rate"]


def connect() -> psycopg.Connection:
    if os.getenv("DATABASE_URL"):
        return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=10)
    # Pass parameters directly; special characters in passwords need no escaping.
    return psycopg.connect(host=os.getenv("POSTGRES_HOST", "localhost"),
                           port=os.getenv("POSTGRES_PORT", "5432"),
                           dbname=os.getenv("POSTGRES_DB", "credit"),
                           user=os.getenv("POSTGRES_USER", "credit_app"),
                           password=os.getenv("POSTGRES_PASSWORD"), connect_timeout=10)


def load_run(connection: psycopg.Connection, manifest: dict) -> dict:
    frames = {}
    for name, columns in {"loans": LOAN_COLUMNS, "economy": ECONOMY_COLUMNS}.items():
        output = manifest["outputs"][name]
        path = Path(output["path"])
        if sha256_file(path) != output["sha256"]:
            raise ValueError(f"Checksum mismatch for {name}; rerun transformation")
        frame = pl.read_parquet(path).select(columns)
        if frame.height != output["rows"] or not frame.height:
            raise ValueError(f"Invalid row count for {name}")
        frames[name] = frame
    if manifest["economic_lag_months"] != 2:
        raise ValueError("Storage views require a two-month economic lag")
    with connection.transaction():
        with connection.cursor() as cur:
            # Serialize our loaders, including initial schema creation.
            cur.execute("SELECT pg_advisory_xact_lock(82180402)")
            cur.execute((config.PROJECT_ROOT / "sql/schema.sql").read_text())
            cur.execute("INSERT INTO credit.pipeline_runs (run_id, manifest) VALUES (%s, %s) "
                        "ON CONFLICT (run_id) DO NOTHING", (manifest["run_id"], Jsonb(manifest)))
            for name, table, columns, keys in [
                ("economy", "economic_observations", ECONOMY_COLUMNS, ["series_id", "observation_date"]),
                ("loans", "loans", LOAN_COLUMNS, ["loan_id"]),
            ]:
                stage = sql.Identifier("stage_" + table)
                target = sql.Identifier("credit", table)
                all_columns = [*columns, "run_id"]
                names = sql.SQL(", ").join(map(sql.Identifier, all_columns))
                cur.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {} INCLUDING DEFAULTS) ON COMMIT DROP").format(stage, target))
                with cur.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(stage, names)) as copy:
                    for row in frames[name].iter_rows():
                        copy.write_row((*row, manifest["run_id"]))
                updates = sql.SQL(", ").join(
                    sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c))
                    for c in all_columns if c not in keys)
                cur.execute(sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {} "
                                    "ON CONFLICT ({}) DO UPDATE SET {}")
                            .format(target, names, names, stage,
                                    sql.SQL(", ").join(map(sql.Identifier, keys)), updates))
    return {name: df.height for name, df in frames.items()}


def load_database(*, manifest_path: Path | None = None) -> dict:
    path = Path(manifest_path or config.DATA_DIR / "clean/latest.json")
    manifest = json.loads(path.read_text())
    with connect() as connection:
        counts = load_run(connection, manifest)
    logging.getLogger(__name__).info("Loaded run %s: %s", manifest["run_id"], counts)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    load_database(manifest_path=args.manifest)


if __name__ == "__main__":
    main()
