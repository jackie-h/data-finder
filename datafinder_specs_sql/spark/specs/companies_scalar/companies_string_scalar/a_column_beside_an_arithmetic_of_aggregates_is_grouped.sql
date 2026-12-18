SELECT t0.category AS `Category`, CAST(SUM(t0.id) AS DOUBLE) / COUNT(t0.id) AS `mean` FROM main.companies AS t0 WHERE t0.id IN (9, 10, 11, 12) GROUP BY t0.category ORDER BY t0.category ASC
