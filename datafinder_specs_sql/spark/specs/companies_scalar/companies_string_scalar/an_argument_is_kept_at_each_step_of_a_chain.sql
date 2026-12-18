SELECT t0.id AS `Id`, LEFT(LOWER(t0.name), 4) AS `lower_then_left`, UPPER(SUBSTRING(t0.name, 2, 3)) AS `substring_then_upper` FROM main.companies AS t0 WHERE t0.id IN (2, 3) ORDER BY t0.id ASC
