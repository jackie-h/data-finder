select "root".id as "Id" from main.companies as "root" where (not "root".name like '%Corp%' or "root".id = 5) order by "Id"
