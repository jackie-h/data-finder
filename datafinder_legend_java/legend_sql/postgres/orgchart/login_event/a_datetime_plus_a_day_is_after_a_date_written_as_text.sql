select "root".id as "Id" from hr.login_events as "root" where ("root".logged_in_at + (INTERVAL '1 DAYS' * 1)) > Timestamp'2025-01-01 00:00:00' order by "Id"
