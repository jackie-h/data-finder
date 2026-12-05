SELECT t0.name AS "Name", t1.name AS "manager" FROM hr.employees AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.id = t0.manager_id AND t1.start_date = '2019-12-31') ORDER BY t0.id ASC NULLS FIRST
