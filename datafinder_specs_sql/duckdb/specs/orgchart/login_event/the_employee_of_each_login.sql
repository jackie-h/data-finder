SELECT t0.id AS "Id", t1.name AS "Employee Name" FROM hr.login_events AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.id = t0.employee_id) ORDER BY t0.id ASC NULLS FIRST
