SELECT t0.category AS "Category", SUM(CASE WHEN t0.category = 'Technology' THEN 5.0 ELSE 1.0 END) AS "Profit" FROM main.companies AS t0 GROUP BY t0.category ORDER BY t0.category ASC NULLS FIRST
