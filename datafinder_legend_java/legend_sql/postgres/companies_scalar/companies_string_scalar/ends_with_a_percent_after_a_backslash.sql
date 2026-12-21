select "root".id as "Id", "root".name as "Name" from main.companies as "root" where "root".name like '%\slash\%' order by "Id"
