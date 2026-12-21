select "root".id as "Id" from main.companies as "root" where "root".name ~ '^(?:.*)$' order by "Id"
