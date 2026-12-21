select "root".name as "Name" from main.companies as "root" where "root".name ~ '^(?:^Beta Corp$)$' order by "Name"
