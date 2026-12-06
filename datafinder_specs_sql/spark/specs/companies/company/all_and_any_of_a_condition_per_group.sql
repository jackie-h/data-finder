SELECT t0.category AS `Category`, COALESCE(BOOL_AND(t0.id > 0), TRUE) AS `All`, COALESCE(BOOL_OR(t0.id > 3), FALSE) AS `Any` FROM main.companies AS t0 GROUP BY t0.category ORDER BY t0.category ASC
