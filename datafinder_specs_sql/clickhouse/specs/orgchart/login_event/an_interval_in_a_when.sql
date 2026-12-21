SELECT t0.id AS "Id", CASE WHEN t0.logged_out_at - t0.logged_in_at > 0.5 THEN 'long' ELSE 'short' END AS "length" FROM hr.login_events AS t0 ORDER BY t0.id ASC NULLS FIRST
