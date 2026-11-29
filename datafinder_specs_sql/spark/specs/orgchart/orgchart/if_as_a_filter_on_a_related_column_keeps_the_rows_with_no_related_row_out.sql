SELECT t0.name AS `Name` FROM hr.employees AS t0 LEFT OUTER JOIN hr.employees AS t1 ON (t1.id = t0.manager_id) WHERE CASE WHEN t1.name = 'Alice' THEN TRUE ELSE FALSE END ORDER BY t0.id ASC
