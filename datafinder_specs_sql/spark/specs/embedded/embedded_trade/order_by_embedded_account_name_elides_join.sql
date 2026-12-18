SELECT t0.sym AS `Symbol` FROM trading.trades AS t0 WHERE t0.in_z <= '2021-06-01 12:00:00' AND (t0.out_z > '2021-06-01 12:00:00' OR t0.out_z IS NULL) ORDER BY t0.acct_name ASC, t0.sym ASC
