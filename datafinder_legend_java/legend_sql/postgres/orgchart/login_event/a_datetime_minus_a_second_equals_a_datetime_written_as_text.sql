select "root".id as "Id" from hr.login_events as "root" where ("root".logged_in_at + (INTERVAL '1 SECONDS' * -1)) = Timestamp'2024-12-31 23:59:58'
