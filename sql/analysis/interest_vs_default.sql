-- Eligible population and FICO bands are defined in src/modeling/population.py.
-- Bands: <660, 660-679, 680-699, 700-719, 720-739, 740-759, 760-779, 780+.
-- Edges: 660, 680, 700, 720, 740, 760, 780.
-- Minimum overlooked cell: 1000 loans. Interest gap: 1 percentage point.
SELECT
    FLOOR(interest_rate)::int AS interest_rate_bin,
    FLOOR(interest_rate)::int::text || '-' || (FLOOR(interest_rate)::int + 1)::text
        AS interest_rate_label,
    COUNT(*)::bigint AS loans,
    SUM(default_flag)::bigint AS defaults,
    AVG(default_flag)::float8 AS default_rate
FROM credit.loan_analysis
WHERE default_flag IS NOT NULL
  AND interest_rate IS NOT NULL
GROUP BY 1, 2
ORDER BY 1;
