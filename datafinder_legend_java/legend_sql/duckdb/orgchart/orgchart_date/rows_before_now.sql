select "root".id as "Id" from hr.employees as "root" where "root".start_date < cast(now() as timestamp) order by "Id"
