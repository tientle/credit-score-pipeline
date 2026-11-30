-- Eligible population and FICO bands are defined in src/modeling/population.py.
-- Bands: <660, 660-679, 680-699, 700-719, 720-739, 740-759, 760-779, 780+.
-- Edges: 660, 680, 700, 720, 740, 760, 780.
-- Minimum overlooked cell: 1000 loans. Interest gap: 1 percentage point.
SELECT
    grade,
    COUNT(*)::bigint AS loans,
    SUM(default_flag)::bigint AS defaults,
    AVG(default_flag)::float8 AS default_rate,
    AVG(interest_rate)::float8 AS mean_interest_rate
FROM credit.loan_analysis
WHERE default_flag IS NOT NULL
  AND grade IS NOT NULL
GROUP BY grade
ORDER BY grade;
