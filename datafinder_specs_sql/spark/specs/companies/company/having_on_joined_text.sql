SELECT t0.category AS `Category`, ARRAY_JOIN(COLLECT_LIST(t0.name), ',') AS `Join Name` FROM main.companies AS t0 GROUP BY t0.category HAVING ARRAY_JOIN(COLLECT_LIST(t0.name), ',') LIKE '%Gamma%'
