SELECT t0.name AS "Name" FROM hr.employees AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.id = t0.manager_id) WHERE (t1.id IS NOT NULL OR t0.id = 1) AND t0.id < 4 ORDER BY t0.id ASC NULLS FIRST
