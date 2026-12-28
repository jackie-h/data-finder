select "root".id as "Id" from hr.login_events as "root" where date_add("root".logged_in_at,to_seconds(-1)) = TIMESTAMP '2024-12-31 23:59:58'
