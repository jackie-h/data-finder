select "root".id as "Id" from hr.login_events as "root" where date_add("root".logged_in_at,to_days(1)) > TIMESTAMP '2025-01-01 00:00:00' order by "Id"
