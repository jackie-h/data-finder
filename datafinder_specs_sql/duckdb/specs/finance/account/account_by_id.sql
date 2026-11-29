SELECT t0.ID AS "Id", t0.ACCT_NAME AS "Name" FROM ref_data.account_master AS t0 WHERE t0.ID = 1 AND t0.in_z <= '2023-12-01 12:00:00' AND (t0.out_z > '2023-12-01 12:00:00' OR t0.out_z IS NULL)
