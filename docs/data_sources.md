# Data Sources & Ingestion

Owner: Gulnar Gasimzade 

This page explains where our data comes from, how to ingest it, what the
ingestion layer produces, and the data facts and limitations the rest of
the team should know about.

---

## 1. Sources

### LendingClub loan data

- **What:** all loans accepted by LendingClub from 2007 to 2018 Q4,
  with credit information (including FICO ranges), income,
  debt-to-income, loan characteristics, interest rates and repayment
  status.
- **Dataset page:**
  https://huggingface.co/datasets/codesignal/lending-club-loan-accepted
- **Direct download (used by the pipeline):**
  https://huggingface.co/datasets/codesignal/lending-club-loan-accepted/resolve/main/accepted_2007_to_2018Q4.csv
- **Provider:** LendingClub public loan data, mirrored on Hugging Face.
- **License:** CC0 1.0 (public domain).
- **Size (verified 2026-11-29):** 1,597 MB CSV, **2,260,701 rows x 151
  columns** = 2,260,668 loans + 33 summary rows (see section 5).
- **Access:** downloaded automatically on the first run into
  `data/landing/lendingclub/` and reused afterwards.
- **Role in the project:** borrower features (including FICO), loan
  pricing, repayment outcome.

### FRED unemployment data

- **What:** U.S. civilian unemployment rate, monthly, seasonally adjusted
  (series `UNRATE`).
- **Series page:** https://fred.stlouisfed.org/series/UNRATE
- **Provider:** Federal Reserve Bank of St. Louis (FRED); underlying data
  from the U.S. Bureau of Labor Statistics.
- **Access:** public CSV endpoint
  `https://fred.stlouisfed.org/graph/fredgraph.csv?id=UNRATE`.
  No API key is needed, so there is no secret to manage.
- **Coverage pulled by default:** 2005-01-01 to the latest month
  (262 monthly rows as of 2026-11-29).
- **Role in the project:** economic context at loan origination.

> **Note on the proposal numbers.** The proposal mentions 331,865 loans x
> 27 columns. That is a filtered, column-selected version of this file,
> not the raw source. Ingestion keeps the complete file; selecting columns
> and filtering rows must happen in the cleaning step, in code, so the
> numbers are reproducible. **TODO (team):** document which filter
> produced 331,865 rows.

---

## 2. How to run ingestion

One-time setup (Windows PowerShell; on macOS/Linux use `python3` and
`source .venv/bin/activate`):

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env      # optional: only to override defaults
```

Run each source:

```powershell
# FRED: downloads directly from the FRED website (~1 second)
python -m src.ingestion.fred

# LendingClub: downloads ~1.6 GB from Hugging Face on the first run
# (a few minutes), then streams it to Parquet (~1 minute)
python -m src.ingestion.lendingclub

# Re-running is cheap: the downloaded file is reused and, if unchanged,
# the run is skipped in a few seconds
python -m src.ingestion.lendingclub

# Force a fresh download and rebuild
python -m src.ingestion.lendingclub --force

# Use a local copy instead of downloading
python -m src.ingestion.lendingclub --source data/landing/lendingclub/accepted_2007_to_2018Q4.csv
```

Disk space: about 3 GB (CSV in `landing/` + Parquet in `raw/`).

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
├── landing/                                # original files, as received
│   ├── lendingclub/accepted_2007_to_2018Q4.csv
│   └── fred/UNRATE.csv
├── raw/                                    # Parquet: input for cleaning
│   ├── lendingclub/
│   │   ├── loans.parquet
│   │   └── loans.manifest.json
│   └── fred/
│       ├── unemployment.parquet
│       └── unemployment.manifest.json
└── metadata/
    └── ingestion_runs.jsonl                # one line per run
```

**`data/raw/lendingclub/loans.parquet`**
- All 151 original columns, **all typed as String**.
- Values are untouched, e.g. `"13.56%"`, `" 36 months"`, `"675.0"`.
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
- `source_url`, `download_url`, `source_file`, `source_sha256`
  (LendingClub)
- per-series URL, date range, `missing_values` and `missing_dates` (FRED)
- `row_count`, `column_count`, `columns`, `schema`
- `null_counts` and `warnings` (LendingClub)
- `output_sha256`, `pipeline_version`, `git_commit`

---

## 4. Checks performed during ingestion

Nothing is written to `data/raw/` unless all fatal checks pass, and every
write is atomic (temporary file + rename).

**Fatal checks** (raise `IngestionError`, nothing written):

- Source file missing, download failed, or unsupported file type
  (LendingClub)
- FRED unreachable after 3 attempts with exponential backoff;
  client errors such as HTTP 404 fail immediately without retrying
- Response is not a valid CSV (e.g. an HTML error page) or is the wrong
  FRED series
- Required columns missing (checked from the header, before the large
  file is processed)
- File has a header but no rows
- Invalid FRED date or non-numeric value (other than the missing markers)
- Any FRED series fails -> the whole FRED run fails (all-or-nothing)

**Non-fatal checks** (recorded as warnings in the log and manifest):

- LendingClub row count differs from the expected 2,260,701
- Completely empty rows
- Columns with no values at all (currently: `member_id`)

**Skips:**

- LendingClub file unchanged since the last successful run
  (same SHA-256) -> run is skipped; use `--force` to rebuild.

---

## 5. Data facts and limitations (read before cleaning and modeling)

### LendingClub: verified facts (2026-11-29)

**Loans per issue year**

| Year | Loans   | Year | Loans   |
|------|---------|------|---------|
| 2007 | 603     | 2013 | 134,814 |
| 2008 | 2,393   | 2014 | 235,629 |
| 2009 | 5,281   | 2015 | 421,095 |
| 2010 | 12,537  | 2016 | 434,407 |
| 2011 | 21,721  | 2017 | 443,579 |
| 2012 | 53,367  | 2018 | 495,242 |

**`loan_status` values**

| Status                                              | Count     |
|-----------------------------------------------------|-----------|
| Fully Paid                                          | 1,076,751 |
| Current                                             | 878,317   |
| Charged Off                                         | 268,559   |
| Late (31-120 days)                                  | 21,467    |
| In Grace Period                                     | 8,436     |
| Late (16-30 days)                                   | 4,349     |
| Does not meet the credit policy. Status:Fully Paid  | 1,988     |
| Does not meet the credit policy. Status:Charged Off | 761       |
| Default                                             | 40        |
| null (summary rows)                                 | 33        |

**What cleaning must handle**

- **33 summary rows.** The last rows of the CSV are not loans: `id`
  contains text such as `"Total amount funded in policy code 1: ..."`
  and all other columns are null. Drop rows where `loan_amnt` is null
  (or `id` is not numeric).
- **`issue_d` format is `Mon-YYYY`** (e.g. `Dec-2015`). Parse it to a
  date on the first day of the month (e.g. `2015-12-01`), which also
  matches FRED's monthly dates.
- **Numbers stored as text.** `int_rate` has a `%` sign, `term` has a
  leading space (`" 36 months"`), FICO values look like `"675.0"`.
- **`member_id` is empty** in every row; drop it.
- **FICO is complete for all real loans** (`fico_range_low` and
  `fico_range_high`, 4 points apart). A common single score is their
  average.

### LendingClub: limitations for modeling

- **Unresolved outcomes (~40% of loans).** `Current`, `Late` and
  `In Grace Period` loans have no final outcome yet; most are 2017-2018
  loans. The target should use finished loans (e.g. Fully Paid vs
  Charged Off/Default). Dropping unresolved loans removes much of the
  most recent data, which affects chronological splits.
- **"Does not meet the credit policy" statuses** (2,749 loans): these stay
  unlabeled. The analysis does not map them to Fully Paid or Charged Off.
- **Only approved loans.** Rejected applicants are not in this file, so
  a model learns only from borrowers LendingClub already accepted
  (selection bias). Findings about "overlooked" borrowers apply within
  this approved population.
- **Post-origination leakage.** Columns describing what happened after
  the loan was issued (e.g. `total_pymnt`, `recoveries`,
  `last_pymnt_d`, `hardship_*`, `settlement_*`) must be excluded from
  predictive features.
- **Self-reported fields.** Income and employment length may be
  unverified.
- **Platform-specific population.** LendingClub ended its peer-to-peer
  lending platform in 2020; results may not generalize to other lenders
  or periods.

### FRED

- **National, not personal.** `UNRATE` is the U.S. rate; it provides
  economic context, not borrower-level risk. State series (e.g. `CAUR`)
  can be added via `FRED_SERIES` to join on `addr_state`.
- **Missing month: October 2025.** No unemployment rate exists for
  2025-10 because household survey data was not collected during the
  2025 federal government shutdown. FRED returns an empty value; it is
  kept as `""` in raw and listed in the manifest's `missing_dates`.
  It does not affect our model: the loans end in 2018.
- **Publication lag.** The rate for month *M* is published in early
  month *M+1*, and LendingClub records only the issue month, not the
  exact date. The transformation step therefore joins each loan to the
  rate from **two months before** its issue month (e.g. a January 2016
  loan uses November 2015). This is a conservative approximation of
  publication timing, not a guarantee: historical release dates are not
  verified, and FRED returns later-revised values. That choice is documented in the
  [storage guide](transformation_storage.md) and is what the model uses.
- **Revisions.** FRED returns the latest revised values, not the values
  first published. This is a small, known look-ahead risk; real-time
  vintages are available in ALFRED if stricter accuracy is needed.