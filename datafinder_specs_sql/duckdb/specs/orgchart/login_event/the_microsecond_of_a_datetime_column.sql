SELECT t0.id AS "Id", EXTRACT(SECOND FROM t0.logged_in_at) AS "second", EXTRACT(MICROSECOND FROM t0.logged_in_at) % 1000000 AS "microsecond" FROM hr.login_events AS t0 ORDER BY t0.id ASC NULLS FIRST
