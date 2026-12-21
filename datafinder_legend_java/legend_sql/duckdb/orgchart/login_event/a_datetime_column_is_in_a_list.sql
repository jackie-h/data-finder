select "root".id as "Id" from hr.login_events as "root" where "root".logged_in_at in (TIMESTAMP '2024-12-31 23:59:59', TIMESTAMP '2025-01-01 00:00:00') order by "Id"
