SELECT t0.id AS "Id", SIN(t0.id) AS "sin", COS(t0.id) AS "cos", TAN(t0.id) AS "tan", ATAN(t0.id) AS "atan", ATAN2(t0.id, 2) AS "atan2" FROM hr.employees AS t0 ORDER BY t0.id ASC NULLS FIRST
