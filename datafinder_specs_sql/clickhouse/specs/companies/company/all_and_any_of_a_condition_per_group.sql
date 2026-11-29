SELECT t0.category AS "Category", minOrNull((t0.id > 0) <> 0) AS "All", maxOrNull((t0.id > 3) <> 0) AS "Any" FROM main.companies AS t0 GROUP BY t0.category ORDER BY t0.category ASC NULLS FIRST
