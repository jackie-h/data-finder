select "root".id as "Id" from hr.login_events as "root" where ("root".logged_out_at is distinct from Timestamp'2025-01-01 00:00:01') order by "Id"
