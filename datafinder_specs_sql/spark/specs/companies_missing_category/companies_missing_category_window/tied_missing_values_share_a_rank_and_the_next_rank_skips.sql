SELECT t0.id AS `Id`, RANK() OVER (ORDER BY t0.category ASC) AS `min_rank`, DENSE_RANK() OVER (ORDER BY t0.category ASC) AS `dense_rank` FROM main.companies AS t0 ORDER BY t0.id ASC
