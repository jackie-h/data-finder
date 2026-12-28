select "root".id as "Id" from hr.employees as "root" where ("root".start_date + (INTERVAL '1 DAYS' * 1)) in (Date'2020-01-01', Date'2023-07-15') order by "Id"
