select "root".id as "Id" from hr.employees as "root" where "root".start_date < cast(today() as timestamp_s) order by "Id"
