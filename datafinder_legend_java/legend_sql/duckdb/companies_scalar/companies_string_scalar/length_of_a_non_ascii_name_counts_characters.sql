select "root".id as "Id", length("root".name) as "Length Name" from main.companies as "root" where "root".id in (6, 7) order by "Id"
