SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE 'Hello' LIKE '%ell%' AND REGEXP_MATCHES('Hello', '^H.*o$') AND t0.id = 1
