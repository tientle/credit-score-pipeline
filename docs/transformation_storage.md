# Person 2: transformation and PostgreSQL storage

This component consumes Person 1's raw string Parquet contract and produces a
validated, queryable loan layer. It implements Polars cleaning, monthly
economic enrichment, clean Parquet, PostgreSQL schema/loading, quality reports,
an [ERD](diagrams/storage_erd.md), and a [data dictionary](data_dictionary.md).
Model training, final analysis queries, Airflow, CI and dashboards remain with
Persons 3-5.

## Branch and integration

This work originally started from `feature/data-ingestion`. The ingestion
PR [#1](https://github.com/tientle/credit-score-pipeline/pull/1) was reviewed and
merged into `main` on November 29, 2026, and this branch was then updated from
`main`. Its PR therefore contains only the transformation/storage additions.
The README links to `data_sources.md` and `principles.md` are preserved.

## Run step by step

From the repository root, using Python 3.10 or later:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
python -m src.ingestion.lendingclub
python -m src.ingestion.fred
python -m src.transformation.pipeline
```

On Windows use `py` to create the environment and
`.venv\Scripts\Activate.ps1` to activate it. The remaining Python commands are
the same. Raw inputs use the filenames in the ingestion guide. `DATA_DIR`
overrides the default root; the transformation CLI also accepts `--raw-dir`
and `--clean-dir`.

Successful runs write:

```text
data/clean/runs/<run_id>/
  loans.parquet
  economy.parquet
  loan_features.parquet
  quality_report.json
  manifest.json
data/clean/latest.json
```

`latest.json` is the publication pointer and contains the same manifest as the
completed run. Read it once and use its output paths. A failed run leaves the
previous pointer intact. Unpublished partial run directories can be removed
manually. Run one transformation publisher at a time; these local files do not
implement a distributed lock. Raw and cleaned data are ignored by Git and
regenerated from code; budget roughly 4 GB of free disk including landing/raw
data and clean outputs. Old successful runs are retained until manually removed.

### PostgreSQL

Use the database supplied by Person 4, or an existing local PostgreSQL 16
database with a role allowed to create the `credit` schema, tables and views.
Set `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER` and
`POSTGRES_PASSWORD` in `.env`; `DATABASE_URL` takes precedence if supplied.
The loader never provisions a database or changes database roles.

```bash
python -m src.storage.load
# Or reload a particular published run:
python -m src.storage.load --manifest data/clean/runs/<run_id>/manifest.json
```

The loader verifies Parquet checksums/row counts, applies `sql/schema.sql`,
records the manifest, streams rows using PostgreSQL COPY into temporary tables,
and upserts on primary keys in one transaction. A constraint or copy failure
rolls back all changes. An advisory transaction lock serializes loaders.
Rerunning the same run does not create duplicate rows or run records.
Upserts update supplied keys but do not delete records absent from a later
input: this is an accumulating analytical store, not automatic snapshot
replacement. Use a fresh database for a different filtered study population.
Existing schema changes require an explicit migration; `IF NOT EXISTS` is
initial setup and repeat loading, not a schema migration system.

Physical tables are `credit.loans`, `credit.economic_observations`, and
`credit.pipeline_runs`. `credit.loan_features` is the outcome-free model input
view; `credit.loan_analysis` adds outcomes for querying. The economy's
composite key prevents join multiplication, loan IDs prevent duplicates, and
foreign keys trace data to its last loading run. Check constraints cover
numerical ranges, FICO consistency and the target/status mapping.

Credentials stay in ignored `.env` files/environment variables; no password is
logged by this code. Person 4 should provision a separate read-only role for
the dashboard and enable TLS for remote database connections.

## Cleaning decisions

- Profile all raw columns for missing values and source types before selecting
  the loan columns. Empty strings and whitespace are missing.
- Parse numeric text, comma separators, percentages and integral IDs/FICO
  endpoints explicitly. Non-finite, malformed or out-of-range values become
  null; missing optional features do not remove a loan. Report conversion/range
  failures, including invalid DTI, separately from raw missing values.
- Require positive integral loan ID, valid issue month and positive amount.
  Reject invalid rows and count overlapping rejection reasons. This removes
  the source's 33 summary rows. Identical selected records deduplicate;
  conflicting selected records for the same loan ID fail publication.
- Keep FICO endpoint mean as the score; reversed ranges are invalid. Income
  stays in USD and interest/DTI stay in percentage points.
- Retain all valid loans. Provisional target: Fully Paid=0; Charged Off or
  Default=1. Current, late, grace-period, missing/unknown and legacy
  credit-policy-exception statuses have null targets. Person 3 kept those
  legacy policy loans unlabeled. Do not treat unresolved loans as
  successful repayments.
- Keep only the documented origination columns. Exclude payment totals,
  last-payment dates, recoveries, hardship, settlement, and last-pulled FICO
  fields. Outcome columns live outside the model-feature output. Imputation
  and category encoding must be fitted only on the training population.

## Economic timing and limitations

LendingClub provides issue **month**, not exact origination day. A previous-month
UNRATE value may be released after the first day of the issue month; BLS lists
reference months and release dates in its
[Employment Situation release calendar](https://www.bls.gov/schedule/news_release/empsit.htm).
This pipeline therefore uses a conservative fixed **two-month observation lag**:
a January 2016 loan matches November 2015 UNRATE. The SQL view uses the same
rule. This supersedes the ingestion guide's suggested one-month join.

The lag is a publication-timing approximation, not verified historical release
availability. FRED supplies latest revised observations; a lag does not undo
later revisions. Strict point-in-time research requires ALFRED vintages and
historical release dates (including exceptional publication delays). Do not
claim this dataset is fully free of economic look-ahead bias. No observation
is filled from a future month or carried forward across a gap; missing months
and missing rates stay null and are flagged. Additional FRED series are ignored
until they have an explicit mapping and timing policy.

The pipeline does not reproduce the proposal's unexplained 331,865-row filter.
Person 3's eligible population is finished loans with a FICO score, documented
in the [analysis guide](analysis_modeling.md). Accepted-only
selection, unresolved outcomes and self-reported income still limit conclusions.

## Validation and handoff

```bash
python -m pytest -q
```

Unit tests cover formats, invalid values, duplicate conflicts, targets,
conservative joins, missing economic data, checksum validation and safe file
publication. PostgreSQL tests require a **new disposable database with no
`credit` schema** and remove the schema afterward:

```bash
# Example disposable container; replace the local test password if desired.
docker run --name credit-person2-test --rm -d \
  -e POSTGRES_PASSWORD=local-test-only -e POSTGRES_DB=credit_test \
  -p 127.0.0.1:55432:5432 postgres:16
# Wait until docker exec credit-person2-test pg_isready -U postgres succeeds.
TEST_DATABASE_URL=postgresql://postgres:local-test-only@localhost:55432/credit_test \
  python -m pytest tests/test_storage.py -q
docker stop credit-person2-test
```

Tests verify real PostgreSQL constraints, foreign keys, idempotent reload,
exact agreement between SQL and Parquet feature rows, and rollback of failed
loads. Without `TEST_DATABASE_URL`, the two database tests explicitly skip.
The inherited live FRED test is independently opt-in via `RUN_INTEGRATION=1`.

For Airflow, call `transform()` from `src.transformation.pipeline` after both
ingestions, then `load_database()` from `src.storage.load`. Both return small
metadata/count dictionaries and raise on failure. Person 3 can query
`credit.loan_analysis` or join the two loan Parquet outputs on `loan_id`.

Full-source validation on November 29, 2026 retained 2,260,668 loans from
2,260,701 raw rows, rejected 33 summary rows, found zero duplicate selected
records and zero missing economic matches. FICO was complete; 4 annual incomes
and 1,713 DTI values were null after cleaning. Of DTI nulls, 1,711 were missing
in source and 2 were invalid negative values. There were 1,345,350 provisionally
labeled outcomes and 915,318 unlabeled loans. These counts describe this source
snapshot; future runs report their own counts in `quality_report.json`.

## Data engineering principles

- **Efficiency:** Polars lazy Parquet projection and streaming collection limit
  the selected in-memory loan table; full raw profiling uses aggregates. Zstd
  Parquet reduces storage. COPY avoids one database insert round trip per row
  ([Psycopg documentation](https://www.psycopg.org/psycopg3/docs/basic/copy.html)).
- **Scalability:** national monthly data is small and joins many-to-one. Loan
  uniqueness checks, deduplication and selected clean frames still use memory
  proportional to loan count; this is a laptop-scale batch implementation,
  not a claim of bounded-memory processing at arbitrary scale. Partitioning
  and incremental loading are future extensions.
- **Data quality and reliability:** explicit casts, reported nulls/rejections,
  duplicate conflict failures, immutable published runs, checksums, database
  constraints and transaction rollback make errors visible and repeatable.
- **Modularity and reusability:** pure cleaning/join functions are separate from
  filesystem publication and PostgreSQL loading, with CLI and Python entry
  points for orchestration. The dictionary and stable feature view give
  downstream teammates a concrete interface.
- **Governance and observability:** manifests connect input hashes, code commit,
  schemas and run timestamps; quality reports expose status and missingness
  counts without copying borrower-level records into logs.
