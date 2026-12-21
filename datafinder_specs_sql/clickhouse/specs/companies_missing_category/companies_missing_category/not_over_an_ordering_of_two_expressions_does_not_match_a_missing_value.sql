SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE NOT (CHAR_LENGTH(t0.category) > CHAR_LENGTH(t0.name)) ORDER BY t0.id ASC NULLS FIRST
