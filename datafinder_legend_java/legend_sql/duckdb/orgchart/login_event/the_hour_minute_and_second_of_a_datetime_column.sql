select "root".id as "Id", hour("root".logged_in_at) as "hour", minute("root".logged_in_at) as "minute", second("root".logged_in_at) as "second" from hr.login_events as "root" order by "Id"
