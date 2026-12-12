SELECT t0.category AS "Category", UPPER(LISTAGG(t0.name, ',' ORDER BY t0.name ASC NULLS FIRST)) AS "names" FROM main.companies AS t0 GROUP BY t0.category ORDER BY t0.category ASC NULLS FIRST
