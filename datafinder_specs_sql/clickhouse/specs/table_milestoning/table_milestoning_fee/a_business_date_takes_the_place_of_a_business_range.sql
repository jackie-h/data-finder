SELECT t0.code AS "Code", t0.amount AS "Amount" FROM mkt.fees AS t0 WHERE t0.in_z <= '2024-06-02' AND t0.out_z > '2024-06-02' AND t0.fee_date = '2024-06-01' ORDER BY t0.code ASC NULLS FIRST
