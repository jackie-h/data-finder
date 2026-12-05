SELECT t0.name AS `Name`, t1.logged_in_at AS `Logins Logged In At` FROM hr.employees AS t0 LEFT OUTER JOIN hr.login_events AS t1 ON (t0.id = t1.employee_id) ORDER BY t0.id ASC, t1.logged_in_at ASC
