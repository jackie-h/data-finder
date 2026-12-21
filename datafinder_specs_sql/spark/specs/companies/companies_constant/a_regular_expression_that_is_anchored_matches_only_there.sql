SELECT t0.id AS `Id` FROM main.companies AS t0 WHERE NOT ('abc' RLIKE '^b') AND 'abc' RLIKE 'b' AND t0.id = 1
