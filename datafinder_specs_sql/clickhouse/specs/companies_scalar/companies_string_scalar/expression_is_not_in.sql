SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE NOT (substringUTF8(t0.name, 1, 4) IN ('beta', 'Hell')) OR substringUTF8(t0.name, 1, 4) IS NULL ORDER BY t0.id ASC NULLS FIRST
