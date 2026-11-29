SELECT t0.code AS `Code`, t0.amount AS `Amount` FROM mkt.rates AS t0 WHERE t0.from_z <= '2021-02-01' AND (t0.thru_z > '2020-12-01' OR t0.thru_z IS NULL) ORDER BY t0.code ASC, t0.amount ASC
