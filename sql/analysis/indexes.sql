-- Additive indexes for the analysis queries. Person 2's loader will not drop them.
CREATE INDEX IF NOT EXISTS loans_default_flag_idx ON credit.loans (default_flag);
CREATE INDEX IF NOT EXISTS loans_fico_score_idx ON credit.loans (fico_score);
