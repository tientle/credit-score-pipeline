# Clean-layer data dictionary

The loan grain is one accepted LendingClub loan, identified by `loan_id`.
Dates are Polars Date / PostgreSQL DATE. String fields are PostgreSQL TEXT,
Float64 fields DOUBLE PRECISION, Int16 SMALLINT, Int64 BIGINT, and Boolean
BOOLEAN. Missing values are null, never zero or a guessed category.

## loans.parquet / credit.loans

| Field | Polars type | Meaning and cleaning rule |
|---|---|---|
| loan_id | Int64 | Source `id`; positive integral identifier; required, primary key |
| issue_date | Date | Source `issue_d`, `Mon-YYYY`; first day of issue month; required |
| loan_amount | Float64 | Source `loan_amnt`, USD; >0 and <=1 billion; required |
| term_months | Int16 | Source `term`; 36 or 60 after removing ` months` and whitespace |
| interest_rate | Float64 | Source `int_rate`; percentage points, 13.56 means 13.56%; [0,100] |
| grade | String | Source grade A-G |
| sub_grade | String | Source subgrade A1-G5 |
| annual_income | Float64 | Source `annual_inc`, USD/year; [0,1 trillion]; no imputation |
| dti | Float64 | Debt-to-income percentage points; [0,1 million]; negative values become null; values >100 may be genuine |
| fico_low | Int16 | Source `fico_range_low`; integral value in [300,850] |
| fico_high | Int16 | Source `fico_range_high`; integral value in [300,850] |
| fico_score | Float64 | Mean of low/high; null if either endpoint is missing/invalid; reversed endpoints both become null |
| loan_status | String | Trimmed original repayment status; outcome only |
| default_flag | Int16 | Fully Paid=0; Charged Off/Default=1; all other statuses=null; outcome only |
| credit_policy_exception | Boolean | Status starts with `Does not meet the credit policy.`; those outcomes remain unlabeled |
| emp_length | String | Trimmed employment-length category; missing retained |
| home_ownership | String | Trimmed source category |
| verification_status | String | Trimmed income-verification category |
| purpose | String | Trimmed source loan-purpose category |
| addr_state | String | Trimmed state abbreviation; national UNRATE is used regardless of state |
| application_type | String | Trimmed individual/joint application category |
| run_id | String | Database only: FK to run that last inserted/updated the row |

Optional categorical columns absent in raw are created as null and reported.
Text categories are preserved for downstream encoding; no fitted encoding,
scaling, outlier clipping, or mean imputation is performed before train/test
splitting. Broad numerical bounds are validation guards, not statistical filters.
Currency fields use double precision for analytical work, not accounting.

## economy.parquet / credit.economic_observations

| Field | Type | Meaning |
|---|---|---|
| series_id | String | `UNRATE` only; part of composite primary key |
| observation_date | Date | First day of reference month; other primary-key component |
| unemployment_rate | Float64 | National seasonally adjusted unemployment, percentage points; [0,100]; missing/invalid values null |
| run_id | String | Database only: FK to last loading run |

## loan_features.parquet / credit.loan_features

Contains every loan column above **except** `loan_status`, `default_flag`,
`credit_policy_exception`, and database `run_id`, plus:

| Field | Type | Meaning |
|---|---|---|
| economic_observation_date | Date | Requested month, exactly two calendar months before issue month |
| series_id | String | Matched series identifier; null when reference month is absent |
| unemployment_rate | Float64 | Matched rate; null if absent or missing; never future-filled |
| economic_data_missing | Boolean | True when the matched rate is null |

`loan_id` is a join key, not a predictive feature. `issue_date` supports
chronological splitting. Economic keys and missingness flags are metadata.
The baseline model uses `fico_score` only. The expanded model adds the
borrower and unemployment fields and leaves out `interest_rate`, `grade`,
and `sub_grade`, because those are lender decisions. The full lists are in
the [analysis guide](analysis_modeling.md).

`credit.loan_analysis` adds the three outcome fields back to the feature view.
The same rows come from joining `loans.parquet` to `loan_features.parquet`
on `loan_id`. The training population is `default_flag IS NOT NULL` with a
non-null `fico_score`.

## Run metadata and quality report

`credit.pipeline_runs` stores `run_id` (TEXT primary key), `loaded_at`
(TIMESTAMPTZ, database transaction time), and the transformation `manifest`
(JSONB). The manifest includes input/output SHA-256 values, file paths, output
schemas and row counts, code commit when available, and economic lag.

`quality_report.json` contains raw row count/schema/missing counts, counts of
invalid or out-of-range transformed values, rejection reasons (may overlap),
removed exact duplicates, cleaned null counts, status counts, missing optional
columns, and unmatched/missing economic values. Paths in manifests describe
the machine producing the run; rerun transformation after moving the project.
