SELECT t1.code AS "Projects Code" FROM hr.employees AS t0 LEFT OUTER JOIN hr.projects AS t1 ON (t0.emp_id = t1.assignee_id) WHERE t0.first_name = 'Bob' ORDER BY t1.code ASC NULLS FIRST
