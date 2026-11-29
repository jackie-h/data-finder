SELECT t0.name AS "Name" FROM hr.employees AS t0 WHERE t0.id * 2 <= (SELECT SUM(t1.id) FROM hr.employees AS t1 WHERE t0.id = t1.manager_id) * 1 ORDER BY t0.name ASC NULLS FIRST
