# Undercurrents of Data Engineering

How our project demonstrates key data engineering principles, with
concrete examples from the code. Each team member fills in the
principles of their component.

| Principle       | Main component(s)          | Owner                       |
|-----------------|----------------------------|-----------------------------|
| Reliability     | Ingestion, orchestration   | Gulnar (ingestion), TBD     |
| Data governance | Ingestion, storage         | Gulnar (ingestion), TBD     |
| Reusability     | Ingestion, transformation  | Gulnar (ingestion), TBD     |
| Modularity      | All                        | TBD                         |
| Scalability     | Storage, transformation    | TBD                         |
| Observability   | Orchestration, dashboard   | TBD                         |
| Efficiency      | Transformation             | TBD                         |
| Security        | Storage, CI/CD             | TBD                         |

---

## Reliability

*The pipeline produces correct data or fails loudly; it never passes on
bad or partial data.*

**Ingestion (`src/ingestion/`):**

- **Fail fast on wrong input.** Missing required columns, empty files,
  HTML error pages instead of CSV, invalid dates or non-numeric values
  all raise `IngestionError` (`utils.validate_columns`,
  `fred.parse_fred_csv`). Airflow then marks the task as failed and
  downstream tasks do not run.
- **Validation caught a real data anomaly.** During development, the
  live FRED check stopped on an empty value for October 2025: no
  unemployment rate exists for that month because survey data was not
  collected during the 2025 government shutdown. Instead of silently
  accepting it, we documented it, treat both `"."` and `""` as explicit
  missing markers (`fred.MISSING_MARKERS`), list the date in the
  manifest (`missing_dates`), and added a regression test.
- **Retries only for transient failures.** `fred.fetch_csv` retries
  network errors, timeouts, HTTP 429 and 5xx with exponential backoff
  (2s, then 4s), but fails immediately on other 4xx errors such as an
  unknown series, where retrying cannot help.
- **No half-written files.** `utils.write_parquet_atomic` writes to a
  temporary file and renames it, so a crash mid-write never leaves a
  corrupt Parquet file behind.
- **All-or-nothing FRED runs.** All series are fetched and validated in
  memory before anything is written; if one fails, nothing changes on
  disk.
- **Idempotent re-runs.** LendingClub ingestion compares the source
  file's SHA-256 with the last successful manifest and skips the run if
  unchanged, so Airflow retries and repeated runs are safe and cheap.
- **Tested.** `tests/test_fred_ingestion.py` and
  `tests/test_lendingclub_ingestion.py` cover the happy path and every
  failure path above, using small fake data. They need no internet or
  real dataset, so they run anywhere, including CI.

## Data governance

*We can always answer: where did this data come from, when, in what
state, and produced by which code?*

**Ingestion:**

- **Lineage via manifests.** Each dataset in `data/raw/` has a
  `*.manifest.json` with source URL, retrieval time (UTC), source and
  output SHA-256 checksums, row/column counts, schema, null counts,
  missing dates, warnings, pipeline version and Git commit. Any number
  in our report can be traced back to an exact source file and code
  version.
- **Audit log.** `data/metadata/ingestion_runs.jsonl` records every run
  (success, skip or failure with the error message).
- **Immutable raw layer.** Original files stay in `data/landing/`;
  `data/raw/` stores them unchanged as strings. All cleaning decisions
  happen later, explicitly, and can be re-run from raw.
- **Documented sources and limits.** `docs/data_sources.md` describes
  each source, the output contract, and known limitations (selection
  bias, post-origination leakage, FRED publication lag, the missing
  October 2025 value).
- **Data stays out of Git.** `.gitignore` excludes everything under
  `data/` and `logs/` (only `.gitkeep` files are tracked), so no dataset
  is published with the code.

## Reusability

*Components can be reused for new sources, new runs and new environments
without code changes.*

**Ingestion:**

- **Shared utilities.** Logging, checksums, atomic writes, column
  validation and metadata live in `src/ingestion/utils.py`; a new source
  only needs its own fetch/parse logic.
- **Configuration, not code edits.** Paths, FRED series, date range,
  required columns and expected row count come from
  `src/ingestion/config.py`, with environment-variable overrides
  documented in `.env.example`. The same code runs on a laptop, in
  Docker and in Airflow.
- **One function per source, usable everywhere.** `ingest_fred()` and
  `ingest_lendingclub()` are plain Python functions that work from the
  command line, from tests, and as Airflow `python_callable`s. Network
  access is injectable (`fetcher=`), which makes them testable offline.
- **Extensible schema.** FRED data is stored in long format
  (`series_id`, `observation_date`, `value`), so adding a state-level
  series is a configuration change (`FRED_SERIES=UNRATE,CAUR`), not a
  schema change.

---

## Modularity

_TBD_

## Scalability

_TBD_

## Observability

_TBD. Ingestion already contributes structured logs
(`logs/ingestion.log`), a run ID on every log line, and the run log
(`data/metadata/ingestion_runs.jsonl`), which a dashboard page could
display._

## Efficiency

_TBD. Ingestion contributes: unchanged LendingClub files are skipped via
checksums, and Parquet with zstd compression is much smaller and faster
to read than CSV._

## Security

_TBD. Ingestion contributes: the FRED endpoint needs no API key,
`.env` and key files are git-ignored, and `.env.example` documents
settings without real values._