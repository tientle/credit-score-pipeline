# Undercurrents of Data Engineering

How our project demonstrates key data engineering principles, with
concrete examples from the code. Each team member fills in the
principles of their component.

| Principle       | Main component(s)          | Owner                       |
|-----------------|----------------------------|-----------------------------|
| Reliability     | Ingestion, orchestration   | Gulnar (ingestion), TBD     |
| Data governance | Ingestion, storage         | Gulnar (ingestion), TBD     |
| Reusability     | Ingestion, transformation  | Gulnar (ingestion), TBD     |
| Scalability     | Ingestion, storage, transformation | Gulnar (ingestion), TBD |
| Efficiency      | Ingestion, transformation  | Gulnar (ingestion), TBD     |
| Modularity      | All                        | TBD                         |
| Observability   | Orchestration, dashboard   | TBD                         |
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

## Data governance

*We can always answer: where did this data come from, when, in what
state, and produced by which code?*

**Ingestion:**

- **Lineage via manifests.** Each dataset in `data/raw/` has a
  `*.manifest.json` with dataset page and download URL, retrieval time
  (UTC), source and output SHA-256 checksums, row/column counts, schema,
  null counts, missing dates, warnings, pipeline version and Git commit.
  Any number in our report can be traced back to an exact source file
  and code version.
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

_TBD: storage and transformation._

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

_TBD: transformation._

## Modularity

_TBD. Ingestion contributes: one module per source (`fred.py`,
`lendingclub.py`) on top of shared `utils.py` and `config.py`, each
exposed as a single entry-point function._

## Observability

_TBD. Ingestion contributes: structured logs (`logs/ingestion.log`), a
run ID on every log line, download progress messages, warnings for data
anomalies, and the run log (`data/metadata/ingestion_runs.jsonl`), which
a dashboard page could display._

## Security

_TBD. Ingestion contributes: both sources are public and need no API
keys, `.env` and key files are git-ignored, and `.env.example`
documents settings without real values._

## Transformation and storage implementation

See [Person 2's implementation examples](transformation_storage.md#data-engineering-principles)
for Polars projection, Parquet compression, COPY loading, data-quality checks,
transactional reliability, modular interfaces, and lineage. These supplement
the ingestion principles above.

## Analysis and modeling implementation

See [Person 3's methodology](analysis_modeling.md#data-engineering-principles)
for the chronological split, train-only preprocessing, SQL aggregates, and
the limits on what the accepted-loan population can support. The baseline
model uses `fico_score` only. The expanded model adds borrower and
unemployment fields and leaves grade and interest rate out of the classifier.
