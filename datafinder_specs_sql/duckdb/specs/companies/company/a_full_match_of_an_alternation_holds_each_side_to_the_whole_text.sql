SELECT t0.name AS "Name" FROM main.companies AS t0 WHERE REGEXP_MATCHES(t0.name, '^(Acme|Acme Corp)$') ORDER BY t0.name ASC NULLS FIRST
