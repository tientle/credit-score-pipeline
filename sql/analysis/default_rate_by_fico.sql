-- Eligible population and FICO bands are defined in src/modeling/population.py.
-- Bands: <660, 660-679, 680-699, 700-719, 720-739, 740-759, 760-779, 780+.
-- Edges: 660, 680, 700, 720, 740, 760, 780.
-- Minimum overlooked cell: 1000 loans. Interest gap: 1 percentage point.
SELECT
    CASE
        WHEN fico_score < 660 THEN '<660'
        WHEN fico_score < 680 THEN '660-679'
        WHEN fico_score < 700 THEN '680-699'
        WHEN fico_score < 720 THEN '700-719'
        WHEN fico_score < 740 THEN '720-739'
        WHEN fico_score < 760 THEN '740-759'
        WHEN fico_score < 780 THEN '760-779'
        ELSE '780+'
    END AS fico_band,
    COUNT(*)::bigint AS loans,
    SUM(default_flag)::bigint AS defaults,
    AVG(default_flag)::float8 AS default_rate,
    AVG(interest_rate)::float8 AS mean_interest_rate
FROM credit.loan_analysis
WHERE default_flag IS NOT NULL
  AND fico_score IS NOT NULL
GROUP BY 1
ORDER BY MIN(fico_score);
