select "root".id as "Id" from hr.employees as "root" where year("root".start_date) in (2019, 2021) order by "Id"
