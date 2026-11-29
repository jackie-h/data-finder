SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE CHAR_LENGTH(t0.category) <> 7 OR CHAR_LENGTH(t0.category) IS NULL ORDER BY t0.id ASC NULLS FIRST
