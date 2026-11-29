SELECT t0.category AS "Category", groupConcat(',')(t0.name) AS "Join Name" FROM main.companies AS t0 GROUP BY t0.category HAVING groupConcat(',')(t0.name) LIKE '%Gamma%'
