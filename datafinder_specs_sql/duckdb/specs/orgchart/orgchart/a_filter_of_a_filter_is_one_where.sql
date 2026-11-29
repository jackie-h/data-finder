SELECT t0.name AS "employeeName" FROM hr.employees AS t0 WHERE (t0.name <> 'Bob' OR t0.name IS NULL) AND (t0.name <> 'Dave' OR t0.name IS NULL) ORDER BY t0.name ASC NULLS FIRST
