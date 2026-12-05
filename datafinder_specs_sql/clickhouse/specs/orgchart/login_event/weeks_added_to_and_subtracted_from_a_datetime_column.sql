SELECT t0.id AS "Id", t0.logged_in_at + INTERVAL '7' DAY AS "next_week", t0.logged_in_at - INTERVAL '14' DAY AS "two_weeks_before" FROM hr.login_events AS t0 ORDER BY t0.id ASC NULLS FIRST
