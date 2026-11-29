SELECT t0.id AS "Id", cume_dist() OVER (ORDER BY t0.id ASC NULLS FIRST) AS "Cume Dist" FROM main.companies AS t0 ORDER BY t0.id ASC NULLS FIRST
