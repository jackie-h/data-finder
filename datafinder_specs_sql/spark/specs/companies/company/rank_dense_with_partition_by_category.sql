SELECT t0.id AS `Id`, DENSE_RANK() OVER (PARTITION BY t0.category ORDER BY t0.id ASC) AS `Dense Rank` FROM main.companies AS t0 ORDER BY t0.id ASC
