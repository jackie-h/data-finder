select "root".id as "Id" from hr.login_events as "root" where "root".logged_in_at in (Date'2025-01-01', Timestamp'2024-02-29 10:00:00') order by "Id"
