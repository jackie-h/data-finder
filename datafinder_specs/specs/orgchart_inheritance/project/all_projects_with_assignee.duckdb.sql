SELECT t0.name AS "Name", t1.first_name AS "Assignee First Name" FROM hr.projects AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.emp_id = t0.assignee_id) ORDER BY t0.name ASC NULLS FIRST
