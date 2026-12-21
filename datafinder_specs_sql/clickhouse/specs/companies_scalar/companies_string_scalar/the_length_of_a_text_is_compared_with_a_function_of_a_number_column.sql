SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE CHAR_LENGTH(t0.name) > ABS(t0.id) ORDER BY t0.id ASC NULLS FIRST
