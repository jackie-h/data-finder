SELECT t0.first_name AS "First Name", t1.first_name AS "Manager First Name" FROM hr.employees AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.emp_id = t0.manager_id) WHERE t0.first_name = 'Bob'
