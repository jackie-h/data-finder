select "root".id as "Id", repeat("root".category, 1) as "Repeat Category" from main.companies as "root" where "root".id in (3, 5, 6) order by "Id"
