# Data Sources & Ingestion

Owner: Gulnar Gasimzade (Person 1, Data Ingestion)

This page explains where our data comes from, how to ingest it, what the
ingestion layer produces, and the data limitations the rest of the team
should know about.

---

## 1. Sources

### LendingClub loan data

- **What:** loan-level records — credit information, income,
  debt-to-income, loan characteristics, interest rates and repayment
  outcomes.
- **Size (per proposal):** 331,865 loans x 27 columns.
- **Provider:** LendingClub, via `TODO: dataset link (e.g. Kaggle page)`.
- **Access:** manual download into `data/landing/lendingclub/`
  (or a direct URL in `LENDINGCLUB_SOURCE`).
- **Formats accepted:** `.csv`, `.csv.gz`, `.zip` (one CSV inside).
- **Role in the project:** borrower features, loan pricing, default outcome.

### FRED unemployment data

- **What:** U.S. civilian unemployment rate, monthly, seasonally adjusted
  (series `UNRATE`).
- **Series page:** https://fred.stlouisfed.org/series/UNRATE
- **Provider:** Federal Reserve Bank of St. Louis (FRED); underlying data
  from the U.S. Bureau of Labor Statistics.
- **Access:** public CSV endpoint
  `https://fred.stlouisfed.org/graph/fredgraph.csv?id=UNRATE`.
  No API key is needed, so there is no secret to manage.
- **Coverage pulled by default:** 2005-01-01 to the latest month.
- **Role in the project:** economic context at loan origination.

> **Open questions (team):**
> 1. Confirm the exact LendingClub file, its link and license.
> 2. Confirm that `LENDINGCLUB_REQUIRED_COLUMNS` in
>    `src/ingestion/config.py` matches our 27 columns.
> 3. If we use the common 27-column Kaggle version, it has no FICO score
>    column; decide what the "credit-score-only" baseline uses
>    (e.g. `grade` / `sub_grade`).

---

## 2. How to run ingestion

One-time setup (Windows PowerShell; on macOS/Linux use `python3` and
`source .venv/bin/activate`):

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env      # adjust values if needed
```

Run each source:

```powershell
# FRED: downloads directly from the FRED website
python -m src.ingestion.fred
python -m src.ingestion.fred --series UNRATE --start 2005-01-01

# LendingClub: first put the file in data/landing/lendingclub/
python -m src.ingestion.lendingclub --source data/landing/lendingclub/loans.csv
python -m src.ingestion.lendingclub --force   # rebuild even if unchanged
```

Run the tests (no internet or real data needed):

```powershell
pytest -q
```

Optional live check against the real FRED server:

```powershell
$env:RUN_INTEGRATION="1"; pytest -m integration; Remove-Item Env:RUN_INTEGRATION
```

### Calling ingestion from Airflow

Both entry points are plain Python functions, so the orchestration DAG can
call them directly:

```python
from airflow.operators.python import PythonOperator
from src.ingestion.fred import ingest_fred
from src.ingestion.lendingclub import ingest_lendingclub

ingest_lc = PythonOperator(
    task_id="ingest_lendingclub",
    python_callable=ingest_lendingclub,
    retries=1,
)
ingest_unemployment = PythonOperator(
    task_id="ingest_fred",
    python_callable=ingest_fred,
    retries=2,
)

# Independent sources -> run in parallel, then feed the cleaning task:
# [ingest_lc, ingest_unemployment] >> clean_and_merge
```

- On failure both functions raise `IngestionError`, which fails the Airflow
  task and stops downstream tasks.
- On success both return the manifest dict (stored by Airflow as an XCom).

---

## 3. Outputs (contract with downstream steps)

```
data/
├── landing/                         # original files, exactly as received
│   ├── lendingclub/<file>.csv|.zip
│   └── fred/UNRATE.csv
├── raw/                             # Parquet copies: input for cleaning
│   ├── lendingclub/
│   │   ├── loans.parquet
│   │   └── loans.manifest.json
│   └── fred/
│       ├── unemployment.parquet
│       └── unemployment.manifest.json
└── metadata/
    └── ingestion_runs.jsonl         # one line per run: success/skip/failure
```

**`data/raw/lendingclub/loans.parquet`**
- All original columns, **all typed as String**.
- Values are untouched, e.g. `"13.56%"`, `" 36 months"`.
- Empty cells are null. Type casting happens in the cleaning step.

**`data/raw/fred/unemployment.parquet`**
- Long format: `series_id`, `observation_date` (`YYYY-MM-DD`), `value`.
- All columns are String; values are exactly as FRED sent them.
- Missing observations appear as `"."` or `""` (empty).
  **Cleaning must convert both to null.**

**Why strings in the raw layer?** Type inference can silently turn
unexpected values into nulls or the wrong type. Keeping raw data as an
exact copy makes every cleaning decision explicit, reviewable, and
repeatable from raw.

### Manifests (`*.manifest.json`)

Every successful run writes a manifest next to the Parquet file with:

- `run_id`, `retrieved_at`, `finished_at`
- `source_url`, `source_file` and `source_sha256` (LendingClub)
- per-series URL, date range, `missing_values` and `missing_dates` (FRED)
- `row_count`, `column_count`, `columns`, `schema`
- `null_counts` and `warnings` (LendingClub)
- `output_sha256`, `pipeline_version`, `git_commit`

---

## 4. Checks performed during ingestion

Nothing is written to `data/raw/` unless all fatal checks pass, and every
write is atomic (temp file + rename).

**Fatal checks** (raise `IngestionError`, nothing written):

- Source file missing / unsupported type (LendingClub)
- FRED unreachable after 3 attempts with exponential backoff;
  client errors such as HTTP 404 fail immediately without retrying
- Response is not a valid CSV (e.g. an HTML error page) or is the wrong
  FRED series
- Required columns missing (LendingClub)
- File has a header but no rows
- Invalid FRED date or non-numeric value (other than the missing markers)
- Any FRED series fails -> the whole FRED run fails (all-or-nothing)

**Non-fatal checks** (recorded as warnings in the log and manifest):

- LendingClub row count differs from the expected 331,865
- Completely empty LendingClub rows

**Skips:**

- LendingClub file unchanged since the last successful run
  (same SHA-256) -> run is skipped; use `--force` to rebuild.

---

## 5. Data limitations (read before modeling)

### LendingClub

- **Only approved loans.** Rejected applicants are not in the data, so a
  model learns only from borrowers LendingClub already accepted
  (selection bias). Findings about "overlooked" borrowers apply within
  this approved population.
- **Unresolved outcomes.** Loans with statuses such as `Current` or
  `Late` have no final outcome yet. Modeling must define the target
  (e.g. Fully Paid vs Charged Off) and how to treat these rows.
- **Post-origination leakage.** Columns describing what happened after
  the loan was issued (payments received, recoveries, last payment date,
  etc.) must be excluded from predictive features.
- **Self-reported fields.** Income and employment length may be
  unverified.
- **Platform-specific population.** LendingClub ended its peer-to-peer
  lending platform in 2020; results may not generalize to other lenders
  or periods.
- **Formatting.** Percentages and terms are text (`"13.56%"`,
  `" 36 months"`); `issue_d` may be in `Mon-YYYY` format. Cleaning must
  parse them.

### FRED

- **National, not personal.** `UNRATE` is the U.S. rate; it provides
  economic context, not borrower-level risk. State series (e.g. `CAUR`)
  can be added via `FRED_SERIES` if we join on borrower state.
- **Missing month: October 2025.** No unemployment rate exists for
  2025-10 because household survey data was not collected during the
  2025 federal government shutdown. FRED returns an empty value; it is
  kept as `""` in raw and listed in the manifest's `missing_dates`.
  This does not affect our model, since the LendingClub loans predate it.
- **Publication lag.** The rate for month *M* is published in early
  month *M+1*. To use only information available at origination, join
  each loan to the rate of the **month before** its issue month.
- **Revisions.** FRED returns the latest revised values, not the values
  first published. This is a small, known look-ahead risk; real-time
  vintages are available in ALFRED if stricter accuracy is needed.