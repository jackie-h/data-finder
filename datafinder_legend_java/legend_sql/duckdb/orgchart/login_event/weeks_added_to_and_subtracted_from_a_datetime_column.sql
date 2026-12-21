select "root".id as "Id", date_add("root".logged_in_at,to_weeks(1)) as "next_week", date_add("root".logged_in_at,to_weeks(-2)) as "two_weeks_before" from hr.login_events as "root" order by "Id"
