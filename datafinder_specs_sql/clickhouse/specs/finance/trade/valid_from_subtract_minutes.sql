SELECT t0.in_z - INTERVAL '5' MINUTE AS "Subtract Minutes Valid From" FROM trading.trades AS t0 WHERE t0.in_z <= '2023-12-01 12:00:00' AND (t0.out_z > '2023-12-01 12:00:00' OR t0.out_z IS NULL)
