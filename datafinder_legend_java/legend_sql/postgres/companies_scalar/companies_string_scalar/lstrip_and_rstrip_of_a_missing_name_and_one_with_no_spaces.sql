select "root".id as "Id", ltrim("root".name) as "lstrip", rtrim("root".name) as "rstrip" from main.companies as "root" where "root".id in (2, 5, 7) order by "Id"
