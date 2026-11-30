# Transformation and storage ERD

```mermaid
erDiagram
    PIPELINE_RUNS ||--o{ LOANS : last_loaded_by
    PIPELINE_RUNS ||--o{ ECONOMIC_OBSERVATIONS : last_loaded_by
    PIPELINE_RUNS {
        text run_id PK
        timestamptz loaded_at
        jsonb manifest
    }
    LOANS {
        bigint loan_id PK
        date issue_date
        double loan_amount
        double fico_score
        text loan_status
        smallint default_flag
        text run_id FK
    }
    ECONOMIC_OBSERVATIONS {
        text series_id PK
        date observation_date PK
        double unemployment_rate
        text run_id FK
    }
```

All objects live in the `credit` schema. The economy table has a composite
primary key `(series_id, observation_date)`. Both physical data tables reference
`pipeline_runs.run_id`; deleting a referenced run is blocked by PostgreSQL.

The economic relationship is a **derived left join**, rather than a loan-table
foreign key: match `UNRATE` at `issue_date - INTERVAL '2 months'`. Missing
observations are valid and preserve the loan. This is implemented in the
`credit.loan_features` view, with `economic_data_missing` indicating absent or
null rates. `credit.loan_analysis` adds repayment outcomes for SQL analysis and
target selection. Neither view stores duplicate data.

No borrower table is invented: `member_id` is entirely empty, so the source
cannot reliably identify repeated borrowers. One row represents one loan.
See [schema.sql](../../sql/schema.sql) for the full columns, checks and indexes,
and the [data dictionary](../data_dictionary.md) for field definitions.
