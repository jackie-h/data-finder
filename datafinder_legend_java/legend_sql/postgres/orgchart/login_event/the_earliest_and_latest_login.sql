select min("root".logged_in_at) as "first", max("root".logged_in_at) as "last" from hr.login_events as "root"
