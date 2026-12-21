select "root".name as "Name" from main.companies as "root" where "root".name ~ '^(?:Acme .*)$' order by "Name"
