select "root".id as "Id" from hr.login_events as "root" where ("root".logged_in_at + (INTERVAL '1 MINUTES' * 30)) in (Timestamp'2024-02-29 10:30:00', Timestamp'2024-06-10 11:00:15') order by "Id"
