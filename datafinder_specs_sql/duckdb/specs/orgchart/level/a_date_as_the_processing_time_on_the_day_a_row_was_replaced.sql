SELECT t0.id AS "Id", t0.level AS "Level", t0.band AS "Band" FROM hr.levels AS t0 WHERE t0.in_z <= '2024-01-01' AND (t0.out_z > '2024-01-01' OR t0.out_z IS NULL) ORDER BY t0.id ASC NULLS FIRST
