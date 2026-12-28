select "root".id as "Id" from hr.login_events as "root" where "root".logged_in_at > TIMESTAMP '2024-12-31 00:00:00' order by "Id"
