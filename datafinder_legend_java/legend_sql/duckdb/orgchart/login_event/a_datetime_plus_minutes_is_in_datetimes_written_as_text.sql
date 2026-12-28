select "root".id as "Id" from hr.login_events as "root" where date_add("root".logged_in_at,to_minutes(30)) in (TIMESTAMP '2024-02-29 10:30:00', TIMESTAMP '2024-06-10 11:00:15') order by "Id"
