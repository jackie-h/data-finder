select "root".id as "Id" from hr.login_events as "root" where "root".logged_in_at in (DATE '2025-01-01', DATE '2024-12-31') order by "Id"
