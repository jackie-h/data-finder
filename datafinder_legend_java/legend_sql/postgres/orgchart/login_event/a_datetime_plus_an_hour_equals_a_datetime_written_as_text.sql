select "root".id as "Id" from hr.login_events as "root" where ("root".logged_in_at + (INTERVAL '1 HOURS' * 1)) = Timestamp'2024-02-29 11:00:00'
