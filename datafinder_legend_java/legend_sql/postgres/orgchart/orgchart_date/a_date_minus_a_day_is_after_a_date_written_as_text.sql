select "root".id as "Id" from hr.employees as "root" where ("root".start_date + (INTERVAL '1 DAYS' * -1)) > Date'2021-02-28' order by "Id"
