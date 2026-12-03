# Undercurrents of Data Engineering

How our project demonstrates key data engineering principles, with
concrete examples from the code, grouped by pipeline component.

| Principle       | Components with examples below                              |
|-----------------|-------------------------------------------------------------|
| Reliability     | Ingestion, transformation, storage, orchestration, CI, dashboard |
| Data governance | Ingestion, transformation, storage, dashboard               |
| Reusability     | Ingestion, transformation, storage, dashboard               |
| Scalability     | Ingestion, transformation, storage, modeling                |
| Efficiency      | Ingestion, storage, analysis, orchestration, dashboard      |
| Modularity      | All components                                              |
| Observability   | Ingestion, transformation, orchestration, CI, dashboard     |
| Security        | Ingestion, storage, infrastructure, dashboard               |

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
- **Check the header before the heavy work.** For the 1.6 GB LendingClub
  file, the 12 required columns (including the FICO columns the baseline
  model depends on) are validated from the header alone
  (`lendingclub.scan_raw_csv`), before any data is processed.
- **Validation surfaced real data anomalies.**
  - FRED: the live check stopped on an empty value for October 2025. No
    unemployment rate exists for that month because survey data was not
    collected during the 2025 government shutdown. We treat both `"."`
    and `""` as explicit missing markers (`fred.MISSING_MARKERS`), list
    the date in the manifest (`missing_dates`), and added a regression
    test.
  - LendingClub: profiling the raw file found 33 summary rows at the end
    of the CSV that are not loans, and a column (`member_id`) that is
    empty in every row. Both are recorded in the manifest and documented
    for the cleaning step instead of being silently dropped.
- **Retries only for transient failures.** `fred.fetch_csv` retries
  network errors, timeouts, HTTP 429 and 5xx with exponential backoff
  (2s, then 4s), but fails immediately on other 4xx errors such as an
  unknown series, where retrying cannot help.
- **No half-written files.** Parquet files are written to a temporary
  file, checked, and only then renamed into place
  (`lendingclub.write_and_profile`, `utils.write_parquet_atomic`).
  Downloads work the same way. A crash never leaves a corrupt file behind.
- **All-or-nothing FRED runs.** All series are fetched and validated in
  memory before anything is written; if one fails, nothing changes on
  disk.
- **Idempotent re-runs.** LendingClub ingestion compares the source
  file's SHA-256 with the last successful manifest and skips the run if
  unchanged, so Airflow retries and repeated runs are safe.
- **Tested at two levels.**
  - Unit tests (`tests/test_fred_ingestion.py`,
    `tests/test_lendingclub_ingestion.py`, 31 tests) cover the happy path
    and every failure path above using small synthetic fixtures. Network
    calls are replaced by fakes, so the tests need no internet or real
    data and run anywhere, including CI.
  - End-to-end runs on the real sources: 2,260,701 LendingClub rows x
    151 columns and 262 FRED monthly observations, plus an optional live
    FRED test (`pytest -m integration`).

**Transformation and storage:**

- Malformed required values are rejected, and conflicting records for
  the same loan ID stop publication.
- A completed clean run is published atomically through `latest.json`;
  a failed run keeps the previous successful pointer.
- PostgreSQL loading verifies clean-file checksums and row counts, then
  upserts in a single transaction. Database constraints enforce ranges,
  FICO consistency and outcome mapping, an advisory lock serializes
  loaders, and failures roll back.

**Orchestration, CI and dashboard:**

- Airflow tasks retry once after two minutes (FRED twice, on top of its
  request-level retries), and a failed task blocks all downstream tasks.
- GitHub Actions runs the full test suite (82 tests) on every push and
  pull request to `main`, including expected failures and an end-to-end
  test that moves 252 synthetic loans through every stage.
- The dashboard falls back to the published metadata snapshot when a
  local quality report is missing, and Docker checks its health endpoint
  every 30 seconds.

## Data governance

*We can always answer: where did this data come from, when, in what
state, and produced by which code?*

**Ingestion:**

- **Lineage via manifests.** Each dataset in `data/raw/` has a
  `*.manifest.json` with dataset page and download URL, retrieval time
  (UTC), source and output SHA-256 checksums, row/column counts, schema,
  null counts, missing dates, warnings, pipeline version and Git commit.
  Any number in our report can be traced back to an exact source file.
  The Git commit is recorded for local runs; inside Docker the field is
  null because the container has no Git metadata (a known limitation).
- **Audit log.** `data/metadata/ingestion_runs.jsonl` records every run
  (success, skip or failure with the error message).
- **Immutable raw layer.** Original files stay in `data/landing/`;
  `data/raw/` stores them unchanged as strings. All cleaning decisions
  (e.g. dropping the 33 summary rows) happen later, explicitly, and can
  be re-run from raw.
- **Documented sources and limits.** `docs/data_sources.md` describes
  each source and its license, the output contract, verified data facts
  (loans per year, `loan_status` distribution) and known limitations
  (unresolved outcomes, selection bias, post-origination leakage, FRED
  publication lag).
- **Loan-level data stays out of Git.** `.gitignore` excludes raw
  downloads, raw and clean Parquet files, and logs, so no loan-level
  data is published with the code. Only small aggregate analytical
  exports (`data/analysis/*.csv` and `*.json`) are committed, because
  the public dashboard reads them.

**Transformation, storage and dashboard:**

- The data dictionary (`docs/data_dictionary.md`) documents field types,
  units and outcome eligibility rules.
- Transformation manifests and quality reports record input and output
  checksums, rejected records and missing values for every run.
- Unresolved loan outcomes are kept as null rather than treated as
  repayments.
- The public dashboard publishes aggregate results only, never
  individual loan records.

## Reusability

*Components can be reused for new sources, new runs and new environments
without code changes.*

**Ingestion:**

- **Shared utilities.** Logging, checksums, atomic writes, column
  validation and metadata live in `src/ingestion/utils.py`; a new source
  only needs its own fetch/parse logic.
- **Configuration, not code edits.** Source URLs, paths, FRED series,
  date range, required columns and expected row count come from
  `src/ingestion/config.py`, with environment-variable overrides
  documented in `.env.example`. The same code runs on a laptop, in
  Docker and in Airflow.
- **One command reproduces the data.** `python -m src.ingestion.lendingclub`
  downloads the dataset from its public source, so every team member and
  every environment gets the identical file (verified by its SHA-256),
  with no manual file sharing.
- **One function per source, usable everywhere.** `ingest_fred()` and
  `ingest_lendingclub()` are plain Python functions that work from the
  command line, from tests, and as Airflow `python_callable`s. Network
  access is injectable, which makes them testable offline.
- **Extensible schema.** FRED data is stored in long format
  (`series_id`, `observation_date`, `value`), so adding a state-level
  series is a configuration change (`FRED_SERIES=UNRATE,CAUR`), not a
  schema change.

**Transformation, storage and dashboard:**

- Every stage has a Python/CLI entry point and a documented Parquet
  contract, so it can run on its own or through Airflow.
- The SQL views `credit.loan_features` (inputs only) and
  `credit.loan_analysis` (inputs plus outcomes) serve both the SQL
  analysis and future downstream consumers.
- The dashboard reuses the same data loaders and chart helpers across
  all five pages.

## Scalability

*The pipeline handles data much larger than memory.*

**Ingestion:**

- **Streaming instead of loading.** The LendingClub CSV (1.6 GB,
  2.26M rows, 151 columns) is never loaded into memory at once.
  `lendingclub.scan_raw_csv` builds a lazy Polars query and
  `sink_parquet` streams it to Parquet in chunks, so the same code works
  on a laptop and would work on a much larger file.
- **Streaming download.** The file is downloaded in 1 MB chunks
  straight to disk, with progress logged every 200 MB.
- **Statistics from Parquet.** Row counts and null counts are computed
  from the columnar Parquet file, not by re-reading the CSV.

**Transformation, storage and modeling:**

- Transformation projects only the selected clean columns from Parquet.
- PostgreSQL loading streams records through `COPY` into temporary
  tables instead of inserting rows one by one.
- Known limit: deduplication, model frames and dense one-hot encoding
  still use memory proportional to the data size, so arbitrary-scale
  processing is not established.

## Efficiency

*No repeated or unnecessary work.*

**Ingestion:**

- **Download once.** The 1.6 GB file is cached in `data/landing/` and
  reused; `--force` downloads it again only when needed.
- **Skip unchanged data.** A re-run on the same file is detected by its
  SHA-256 and skipped: about 3 seconds instead of about 2 minutes for a
  full run.
- **Compact columnar storage.** Raw data is stored as Parquet with zstd
  compression, which is smaller than CSV and much faster to query by
  column.

**Storage, analysis, orchestration and dashboard:**

- Bulk `COPY` loads PostgreSQL much faster than row-by-row inserts.
- SQL aggregates are precomputed and exported as small CSV files, so the
  dashboard never reprocesses millions of loan records.
- The two ingestion tasks run in parallel in Airflow.
- The dashboard caches data reads for five minutes.

## Modularity

*Each component has one responsibility and a defined interface.*

- **Ingestion:** one module per source (`fred.py`, `lendingclub.py`) on
  top of shared `utils.py` and `config.py`, each exposed as a single
  entry-point function.
- **Pipeline:** ingestion, transformation, storage, modeling and the
  dashboard are separate modules that hand data to each other through
  documented Parquet files, SQL views and analytical exports.
- **Orchestration:** Airflow tasks are thin wrappers that call each
  component's public function instead of duplicating its logic, and
  import heavy libraries only when the task runs.
- **Dashboard:** application layout (`dashboard/app.py`), data loading
  (`dashboard/data_loader.py`) and charts (`dashboard/charts.py`) are
  separate.

## Observability

*Failures, data quality and lineage are visible, not hidden.*

- **Ingestion:** structured logs (`logs/ingestion.log`), a run ID on
  every log line, download progress messages, warnings for data
  anomalies, and the run log (`data/metadata/ingestion_runs.jsonl`).
- **Transformation:** quality reports record rejected records, missing
  values and record counts for every run.
- **Orchestration and CI:** Airflow shows task states, retries and
  failures; GitHub Actions shows test and container-build results for
  every push.
- **Dashboard:** the Data Quality page shows processed and rejected
  records, missing values and run IDs. Comparing transformation and
  model run IDs confirms that the displayed results come from the same
  pipeline run.

## Security

*Access is limited to what each part needs.*

- **Ingestion:** both sources are public and need no API keys; `.env`
  and key files are git-ignored, and `.env.example` documents settings
  without real values.
- **Database:** separate PostgreSQL roles for Airflow metadata, the
  pipeline owner and the dashboard; the dashboard role is read-only.
- **Infrastructure:** `.env` is also excluded from the Docker build
  context, and local service ports are bound to the loopback interface.
- **Dashboard:** the public snapshot mode needs no database password and
  exposes only aggregate results.
- **Known limit:** this is a local research setup. External deployment
  would need TLS, managed secrets, hardened network access and
  operational monitoring.

---

## Component documentation

### Transformation and storage implementation

See [Person 2's implementation examples](transformation_storage.md#data-engineering-principles)
for Polars projection, Parquet compression, COPY loading, data-quality checks,
transactional reliability, modular interfaces, and lineage. These supplement
the ingestion principles above.

### Analysis and modeling implementation

See [Person 3's methodology](analysis_modeling.md#data-engineering-principles)
for the chronological split, train-only preprocessing, SQL aggregates, and
the limits on what the accepted-loan population can support. The baseline
model uses `fico_score` only. The expanded model adds borrower and
unemployment fields and leaves grade and interest rate out of the classifier.

### Infrastructure and dashboard

See [infrastructure.md](infrastructure.md) for Docker, Airflow and CI, and
[dashboard.md](dashboard.md) for the dashboard's deployment modes and tests.