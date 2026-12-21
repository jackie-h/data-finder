SELECT t0.id AS `Id`, LAG(t0.id, 2) OVER (ORDER BY t0.id ASC) AS `two_before`, LEAD(t0.id, 2) OVER (ORDER BY t0.id ASC) AS `two_after` FROM main.companies AS t0 ORDER BY t0.id ASC
