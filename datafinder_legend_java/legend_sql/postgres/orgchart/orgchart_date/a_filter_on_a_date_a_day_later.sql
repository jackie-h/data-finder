select "root".id as "Id" from hr.employees as "root" where "root".start_date = (Date'2020-02-28' + (INTERVAL '1 DAYS' * 1))
