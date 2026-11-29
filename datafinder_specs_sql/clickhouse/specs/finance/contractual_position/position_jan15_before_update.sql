SELECT t0.QUANTITY AS "Quantity" FROM trading.contractualposition AS t0 WHERE t0.in_z <= '2023-01-12 12:00:00' AND (t0.out_z > '2023-01-12 12:00:00' OR t0.out_z IS NULL) AND t0.DATE = '2023-01-15'
