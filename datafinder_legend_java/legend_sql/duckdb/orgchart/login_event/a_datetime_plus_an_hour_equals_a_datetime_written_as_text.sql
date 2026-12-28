select "root".id as "Id" from hr.login_events as "root" where date_add("root".logged_in_at,to_hours(1)) = TIMESTAMP '2024-02-29 11:00:00'
