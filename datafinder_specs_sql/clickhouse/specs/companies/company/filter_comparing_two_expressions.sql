SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE CHAR_LENGTH(t0.name) > CHAR_LENGTH(t0.category) + 1 ORDER BY t0.id ASC NULLS FIRST
