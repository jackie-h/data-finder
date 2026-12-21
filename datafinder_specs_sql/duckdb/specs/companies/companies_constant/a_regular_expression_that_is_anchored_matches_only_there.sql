SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE NOT (REGEXP_MATCHES('abc', '^b')) AND REGEXP_MATCHES('abc', 'b') AND t0.id = 1
