-- Owned objects are namespaced; reruns preserve existing records.
CREATE SCHEMA IF NOT EXISTS credit;

CREATE TABLE IF NOT EXISTS credit.pipeline_runs (
    run_id TEXT PRIMARY KEY,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    manifest JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS credit.economic_observations (
    series_id TEXT NOT NULL CHECK (series_id = 'UNRATE'),
    observation_date DATE NOT NULL CHECK (EXTRACT(DAY FROM observation_date) = 1),
    unemployment_rate DOUBLE PRECISION CHECK (unemployment_rate BETWEEN 0 AND 100),
    run_id TEXT NOT NULL REFERENCES credit.pipeline_runs(run_id),
    PRIMARY KEY (series_id, observation_date)
);

CREATE TABLE IF NOT EXISTS credit.loans (
    loan_id BIGINT PRIMARY KEY CHECK (loan_id > 0),
    issue_date DATE NOT NULL CHECK (EXTRACT(DAY FROM issue_date) = 1),
    loan_amount DOUBLE PRECISION NOT NULL CHECK (loan_amount > 0 AND loan_amount <= 1e9),
    term_months SMALLINT CHECK (term_months IN (36, 60)),
    interest_rate DOUBLE PRECISION CHECK (interest_rate BETWEEN 0 AND 100),
    grade TEXT CHECK (grade ~ '^[A-G]$'),
    sub_grade TEXT CHECK (sub_grade ~ '^[A-G][1-5]$'),
    annual_income DOUBLE PRECISION CHECK (annual_income BETWEEN 0 AND 1e12),
    dti DOUBLE PRECISION CHECK (dti BETWEEN 0 AND 1e6),
    fico_low SMALLINT CHECK (fico_low BETWEEN 300 AND 850),
    fico_high SMALLINT CHECK (fico_high BETWEEN 300 AND 850),
    fico_score DOUBLE PRECISION,
    loan_status TEXT,
    default_flag SMALLINT CHECK (default_flag IN (0, 1)),
    credit_policy_exception BOOLEAN NOT NULL,
    emp_length TEXT,
    home_ownership TEXT,
    verification_status TEXT,
    purpose TEXT,
    addr_state TEXT,
    application_type TEXT,
    run_id TEXT NOT NULL REFERENCES credit.pipeline_runs(run_id),
    CHECK (fico_low <= fico_high),
    CHECK (fico_score IS NOT DISTINCT FROM ((fico_low + fico_high) / 2.0)),
    CHECK (default_flag IS NOT DISTINCT FROM CASE
        WHEN loan_status = 'Fully Paid' THEN 0::SMALLINT
        WHEN loan_status IN ('Charged Off', 'Default') THEN 1::SMALLINT
        ELSE NULL::SMALLINT END)
);
CREATE INDEX IF NOT EXISTS loans_issue_date_idx ON credit.loans(issue_date);
CREATE INDEX IF NOT EXISTS loans_grade_idx ON credit.loans(grade);

-- Both views use the same fixed two-month lag as the Parquet pipeline.
-- No outcomes or post-origination source columns enter loan_features.
CREATE OR REPLACE VIEW credit.loan_features AS
SELECT l.loan_id, l.issue_date, l.loan_amount, l.term_months, l.interest_rate,
       l.grade, l.sub_grade, l.annual_income, l.dti, l.fico_low, l.fico_high,
       l.fico_score, l.emp_length, l.home_ownership, l.verification_status,
       l.purpose, l.addr_state, l.application_type,
       (l.issue_date - INTERVAL '2 months')::DATE AS economic_observation_date,
       e.series_id, e.unemployment_rate,
       (e.unemployment_rate IS NULL) AS economic_data_missing
FROM credit.loans l
LEFT JOIN credit.economic_observations e
  ON e.series_id = 'UNRATE'
 AND e.observation_date = (l.issue_date - INTERVAL '2 months')::DATE;

CREATE OR REPLACE VIEW credit.loan_analysis AS
SELECT f.*, l.loan_status, l.default_flag, l.credit_policy_exception
FROM credit.loan_features f JOIN credit.loans l USING (loan_id);
