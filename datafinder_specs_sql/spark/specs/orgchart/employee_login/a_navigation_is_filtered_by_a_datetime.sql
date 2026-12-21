SELECT t0.name AS `Name`, t1.id AS `login` FROM hr.employees AS t0 LEFT OUTER JOIN hr.login_events AS t1 ON (t0.id = t1.employee_id AND t1.logged_in_at = '2024-02-29 10:00:00') ORDER BY t0.id ASC
