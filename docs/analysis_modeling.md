# Person 3: SQL analysis and logistic models

This component answers the project questions on top of the clean loan layer.
It defines who can be scored, summarizes default patterns in SQL, and trains
two logistic regression models on one chronological split. Airflow, CI, and
the Streamlit dashboard remain with Persons 4 and 5.

The measured comparison for the November 30, 2026 run is committed under
`data/analysis/`. Raw downloads and Parquet stay out of Git. A later run
replaces those tables by following the commands below.

## Population

A loan is eligible when `default_flag IS NOT NULL`:

- Fully Paid is 0.
- Charged Off or Default is 1.
- Current, late, and grace-period loans stay out. Their outcome is not known,
  and coding them as repaid would understate the default rate.
- Legacy "Does not meet the credit policy" loans stay out. Their flag is
  already null. The original status text remains on `loan_status`.
- The proposal's unexplained 331,865-row filter is not applied.

Both models use the same rows: eligible loans with a non-null `fico_score`.
On the validated November 2026 snapshot, FICO was complete for every real
loan, so this is the resolved-outcome population (1,345,350 loans:
1,076,751 repaid and 268,599 charged off or default).

The positive class is default (`default_flag = 1`).

## What the models may see

| Model | Inputs |
|---|---|
| Baseline | `fico_score` only |
| Expanded | `fico_score`, `loan_amount`, `term_months`, `annual_income`, `dti`, `unemployment_rate`, `emp_length`, `home_ownership`, `verification_status`, `purpose`, `application_type`, `addr_state` |

`interest_rate`, `grade`, and `sub_grade` are LendingClub's own decision.
They stay in the SQL analysis, because the research questions ask about
grade and rate, and they stay out of both classifiers. `loan_id` is a key,
not a feature. Outcome columns and post-origination fields are excluded.
The clean feature file already omits payments, recoveries, and last-payment
FICO.

Missing numeric values are filled with the training-period median and then
scaled. Missing categories, including employment length, become the level
`Missing` and are one-hot encoded. Unknown categories in the test period
are ignored. The imputer, scaler, and encoder are fit on the training rows
only.

## Chronological split and threshold

Eligible loans are ordered by `issue_date`. The cutoff is the first day of
the issue month that contains the loan at which the cumulative count reaches
80 percent. Training loans were issued before that month. Test loans were
issued in that month or later. The cutoff is computed from the data and
stored in the result files. The split is not random.

About one in five labeled loans default. Each logistic regression uses
`class_weight="balanced"`. The decision threshold is the value in
`0, 0.001, ..., 1` that maximizes F1 on the training scores. Ties keep the
lower threshold. That frozen threshold is applied once to the test period
for precision, recall, and the confusion matrix. ROC-AUC does not use it.

Unemployment is the national UNRATE from two months before the issue month,
as published by the storage layer. This step does not rejoin FRED.

## Overlooked segments

Within each FICO band, loans are grouped by `purpose` and, separately, by
`home_ownership`. A cell is reported when all three are true:

- at least 1,000 eligible loans
- default rate at or below that FICO band's default rate
- mean interest rate at least 1 percentage point above that band's mean rate

Those borrowers looked the same on FICO, defaulted no more often than their
band, and still paid more. The result is a description of pricing inside
the accepted-loan portfolio. It is not a claim about rejected applicants,
and it is not a causal estimate.

FICO bands, shared by the SQL and `src/modeling/population.py`, are `<660`,
then 20-point bands from 660 through 779, then `780+`. A score of 660 is in
`660-679`. A score of 780 is in `780+`.

## Run

From the repository root, after ingestion and transformation:

```bash
python -m src.modeling.train
python -m src.storage.load
python -m src.modeling.analyze
```

`train` reads `data/clean/latest.json` and joins `loan_features.parquet` to
`loans.parquet` on `loan_id`. It does not need PostgreSQL. `analyze` reads
`credit.loan_analysis` with the same `DATABASE_URL` or `POSTGRES_*`
variables as the loader, creates two extra indexes if they are missing, and
writes the summary CSVs. Both functions return a small dictionary and raise
on failure, so an Airflow task can call them directly:

```python
from src.modeling.analyze import analyze
from src.modeling.train import train
```

Optional paths:

```bash
python -m src.modeling.train --manifest data/clean/runs/<run_id>/manifest.json --output-dir data/analysis
python -m src.modeling.analyze --output-dir data/analysis
```

Unit tests do not need the full file or a database:

```bash
python -m pytest tests/test_modeling.py -q
```

## Dashboard exports

All files are under `data/analysis/`.

### `default_rate_by_fico.csv`

| Column | Meaning |
|---|---|
| fico_band | `<660`, `660-679`, …, `780+` |
| loans | Eligible loans in the band |
| defaults | Loans with `default_flag = 1` |
| default_rate | Defaults divided by loans |
| mean_interest_rate | Mean note rate, percentage points |

### `default_rate_by_grade.csv`

| Column | Meaning |
|---|---|
| grade | Letter grade A–G |
| loans | Eligible loans with that grade |
| defaults | Loans with `default_flag = 1` |
| default_rate | Defaults divided by loans |
| mean_interest_rate | Mean note rate, percentage points |

### `interest_vs_default.csv`

| Column | Meaning |
|---|---|
| interest_rate_bin | Floor of the note rate, for example 13 means 13.00–13.99 |
| interest_rate_label | `13-14` for that same bin |
| loans | Eligible loans in the bin |
| defaults | Loans with `default_flag = 1` |
| default_rate | Defaults divided by loans |

### `overlooked_segments.csv`

| Column | Meaning |
|---|---|
| segment_type | `purpose` or `home_ownership` |
| fico_band | Band the cell is compared with |
| segment_value | Purpose or home-ownership value. Nulls are labeled `Missing` |
| loans | Loans in the cell |
| default_rate | Cell default rate |
| mean_interest_rate | Cell mean note rate |
| band_default_rate | Default rate of the whole FICO band |
| band_mean_interest_rate | Mean note rate of the whole FICO band |

Rows are ordered by the interest-rate gap, largest first. A gap of 1.0 means
one percentage point.

### `model_metrics.json`

`population` holds `eligible`, `train`, `test`, `cutoff` (`YYYY-MM-DD`),
`positive_rate_train`, and `positive_rate_test`.

`baseline` and `expanded` each hold `roc_auc`, `precision`, `recall`,
`threshold`, and `confusion_matrix` as `[[tn, fp], [fn, tp]]`.

`features` repeats the two input lists. `excluded_as_lender_decisions`
lists `grade`, `sub_grade`, and `interest_rate`. `source` records the
transformation `run_id`, the git commit, and the SHA-256 of the two
Parquet inputs.

### `model_metrics.csv`

One row per model: `model`, `roc_auc`, `precision`, `recall`, `threshold`,
`tn`, `fp`, `fn`, `tp`.

### `split.json`

The `population` object from `model_metrics.json`, written on its own so a
later run can be compared without opening the full metrics file.

## Findings

These numbers are from clean run `20261130T182042Z-b0178553` on November 30, 2026. Cleaning started from 2,260,701 raw rows, removed 33 summary rows, and kept 2,260,668 loans. Every loan matched an unemployment rate. Of those loans, 1,345,350 had a finished outcome. The other 915,318 stayed unlabeled.

The chronological cutoff is October 1, 2016. Training used 1,062,380 earlier loans, of which 19.5% defaulted. Testing used 282,970 loans issued from that month on, of which 21.8% defaulted.

The credit-score model reached ROC-AUC 0.600, precision 0.260, and recall 0.733 at threshold 0.458. On the test loans it caught 45,230 defaults, missed 16,513, correctly called 92,463 repayments, and falsely flagged 128,764 repayments. The expanded model reached ROC-AUC 0.676, precision 0.318, and recall 0.625 at threshold 0.514. It caught 38,597 defaults, missed 23,146, correctly called 138,638 repayments, and falsely flagged 82,589 repayments. The extra borrower and unemployment fields rank loans better and make a default warning more often correct. They also miss more of the real defaults.

Default rate and interest rate both fall as the credit score rises. Finished loans scored 660–679 defaulted 25.3% of the time at a mean rate of 15.1%. Loans scored 780 or above defaulted 7.1% of the time at a mean rate of 8.2%. The band below 660 contains 2 loans. By letter grade, A defaulted 6.0% of the time at a mean rate of 7.1%, and G defaulted 49.9% of the time at a mean rate of 27.7%. Across interest-rate bins, loans at 5–6% defaulted 3.5% of the time and loans at 28–29% defaulted 50.9% of the time.

One cell met the overlooked-segment rule. Inside the 660–679 band, 26,656 loans with purpose `other` defaulted 25.0% of the time, just under that band's 25.3%, while paying 16.4% interest against the band's 15.1%.

## Limitations

- Only accepted loans are observed, so the model cannot say who should have
  been approved from the rejected population. "Overlooked" here means a
  pricing pattern among loans LendingClub already made.
- Dropping unresolved loans removes most 2017–2018 originations. The test
  period is the latest resolved loans, not the raw latest origination year.
  Loans that resolve early are more likely to be labeled.
- Issue date is a month, not a day. Unemployment is the national rate from
  two months earlier, and the FRED value includes later revisions. This is
  not an ALFRED vintage.
- Income and employment length can be self-reported. `verification_status`
  is in the expanded model so verified and unverified income are not
  treated as the same.
- A lower default rate together with a higher interest rate, inside one
  FICO band, is not proof of unfair treatment and is not a causal estimate.
- The class-balanced threshold maximizes training F1. It is not a lending
  policy, and a different cost for missed defaults would choose a different
  threshold.

## Data engineering principles

- **Reproducibility:** the eligible predicate, band edges, feature lists,
  80 percent rule, and threshold grid live in `src/modeling/population.py`
  and `src/modeling/train.py`. The metrics file records the cutoff, the
  transformation run, the git commit, and the input checksums.
- **Reliability:** unresolved loans cannot enter the labels. Tests reject
  outcome and price columns in the feature lists, require every training
  date to precede every test date, and check that the median imputer does
  not see the test period.
- **Efficiency:** the dashboard aggregates are SQL `GROUP BY`s over the
  indexed outcome and score columns. The models read the already-joined
  Parquet columns they use, not the 151-column raw file.
- **Responsible use:** the write-up states selection bias, self-reported
  income, censored recent loans, revised unemployment, and the descriptive
  limit of the segment table. Grade and interest rate are studied as
  lender decisions rather than treated as borrower facts in the classifier.
