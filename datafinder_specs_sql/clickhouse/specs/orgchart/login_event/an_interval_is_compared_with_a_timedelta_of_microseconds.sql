SELECT t0.id AS "Id" FROM hr.login_events AS t0 WHERE t0.logged_out_at - t0.logged_in_at > 0.5 ORDER BY t0.id ASC NULLS FIRST
