SELECT t0.name AS `Name` FROM hr.employees AS t0 WHERE (SELECT COUNT(t1.id) FROM hr.employees AS t1 WHERE t0.id = t1.manager_id) >= 1 AND (t0.name <> 'Alice' OR t0.name IS NULL) ORDER BY t0.name ASC
