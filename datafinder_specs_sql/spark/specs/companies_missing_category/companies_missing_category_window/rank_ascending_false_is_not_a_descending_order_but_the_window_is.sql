SELECT t0.id AS `Id`, RANK() OVER (ORDER BY t0.id ASC) AS `asked_descending`, RANK() OVER (ORDER BY t0.id DESC) AS `window_descending` FROM main.companies AS t0 ORDER BY t0.id ASC
