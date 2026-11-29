SELECT t0.id AS `Id`, t0.category AS `Category`, FIRST_VALUE(t0.id) OVER (PARTITION BY t0.category ORDER BY t0.id ASC) AS `First Id` FROM main.companies AS t0 ORDER BY t0.id ASC
