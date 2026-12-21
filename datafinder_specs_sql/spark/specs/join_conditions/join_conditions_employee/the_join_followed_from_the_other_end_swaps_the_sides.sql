SELECT t0.id AS `Id`, t1.name AS `Reports Name` FROM org.staff AS t0 LEFT OUTER JOIN org.staff AS t1 ON (t0.id = t1.manager_id AND t1.active = 1 AND t0.active = 1) ORDER BY t0.id ASC, t1.name ASC
