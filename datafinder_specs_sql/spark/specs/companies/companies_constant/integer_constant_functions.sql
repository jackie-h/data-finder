SELECT ABS(-3) AS `abs`, (7 % 3 + 3) % 3 AS `mod`, CAST(POWER(2, 3) AS BIGINT) AS `power`, 7 AS `round`, SQRT(16) AS `sqrt`, EXP(0) AS `exp`, LN(1) AS `log` FROM main.companies AS t0 WHERE t0.id = 1
