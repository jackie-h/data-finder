SELECT t0.name AS `Name`, t0.code AS `Code` FROM hr.projects AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.emp_id = t0.assignee_id) WHERE t1.department = 'Engineering' ORDER BY t0.code ASC
