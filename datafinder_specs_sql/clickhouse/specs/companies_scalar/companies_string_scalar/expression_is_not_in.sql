SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE NOT (SUBSTRING(t0.name, 1, 4) IN ('beta', 'Hell')) OR SUBSTRING(t0.name, 1, 4) IS NULL ORDER BY t0.id ASC NULLS FIRST
