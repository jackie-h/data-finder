SELECT t0.sym AS `Symbol` FROM trading.trades AS t0 WHERE EXTRACT(YEAR FROM t0.in_z) = 2020 AND t0.in_z <= '2023-12-01 12:00:00' AND (t0.out_z > '2023-12-01 12:00:00' OR t0.out_z IS NULL)
