SELECT t0.category AS "Category", LISTAGG(t0.name, '|' ORDER BY t0.name DESC) AS "Join Name" FROM main.companies AS t0 GROUP BY t0.category ORDER BY t0.category ASC NULLS FIRST
