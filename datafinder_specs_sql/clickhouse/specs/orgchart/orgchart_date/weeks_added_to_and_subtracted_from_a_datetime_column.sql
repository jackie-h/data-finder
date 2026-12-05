SELECT t0.id AS "Id", t0.last_login + INTERVAL '7' DAY AS "next_week", t0.last_login - INTERVAL '14' DAY AS "two_weeks_before" FROM hr.employees AS t0 ORDER BY t0.id ASC NULLS FIRST
