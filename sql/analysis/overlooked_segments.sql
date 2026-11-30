-- Eligible population and FICO bands are defined in src/modeling/population.py.
-- Bands: <660, 660-679, 680-699, 700-719, 720-739, 740-759, 760-779, 780+.
-- Edges: 660, 680, 700, 720, 740, 760, 780.
-- Minimum overlooked cell: 1000 loans. Interest gap: 1 percentage point.
-- A cell is kept when it is at least as creditworthy as its own FICO band
-- and its mean interest rate is at least 1 percentage point higher.
WITH eligible AS (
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
        COALESCE(purpose, 'Missing') AS purpose,
        COALESCE(home_ownership, 'Missing') AS home_ownership,
        default_flag,
        interest_rate
    FROM credit.loan_analysis
    WHERE default_flag IS NOT NULL
      AND fico_score IS NOT NULL
),
bands AS (
    SELECT
        fico_band,
        COUNT(*)::bigint AS band_loans,
        AVG(default_flag)::float8 AS band_default_rate,
        AVG(interest_rate)::float8 AS band_mean_interest_rate
    FROM eligible
    GROUP BY fico_band
),
cells AS (
    SELECT
        'purpose' AS segment_type,
        fico_band,
        purpose AS segment_value,
        COUNT(*)::bigint AS loans,
        AVG(default_flag)::float8 AS default_rate,
        AVG(interest_rate)::float8 AS mean_interest_rate
    FROM eligible
    GROUP BY fico_band, purpose
    UNION ALL
    SELECT
        'home_ownership',
        fico_band,
        home_ownership,
        COUNT(*)::bigint,
        AVG(default_flag)::float8,
        AVG(interest_rate)::float8
    FROM eligible
    GROUP BY fico_band, home_ownership
)
SELECT
    c.segment_type,
    c.fico_band,
    c.segment_value,
    c.loans,
    c.default_rate,
    c.mean_interest_rate,
    b.band_default_rate,
    b.band_mean_interest_rate
FROM cells AS c
JOIN bands AS b USING (fico_band)
WHERE c.loans >= 1000
  AND c.default_rate <= b.band_default_rate
  AND c.mean_interest_rate >= b.band_mean_interest_rate + 1
ORDER BY (c.mean_interest_rate - b.band_mean_interest_rate) DESC, c.loans DESC;
