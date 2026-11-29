SELECT t0.first_name AS `First Name`, t1.name AS `Projects Name` FROM hr.employees AS t0 LEFT OUTER JOIN hr.projects AS t1 ON (t0.emp_id = t1.assignee_id) ORDER BY t0.first_name ASC, t1.name ASC
