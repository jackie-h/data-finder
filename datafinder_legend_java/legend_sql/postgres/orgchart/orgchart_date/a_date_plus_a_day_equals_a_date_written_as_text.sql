select "root".id as "Id" from hr.employees as "root" where ("root".start_date + (INTERVAL '1 DAYS' * 1)) = Text'2020-01-01'
