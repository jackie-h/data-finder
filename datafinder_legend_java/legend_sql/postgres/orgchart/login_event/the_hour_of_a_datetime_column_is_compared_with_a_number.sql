select "root".id as "Id" from hr.login_events as "root" where date_part('hour', "root".logged_in_at) >= 10 order by "Id"
