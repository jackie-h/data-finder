select "root".name as "Name" from main.companies as "root" where "root".name ~ '^(?:Acme|Acme Corp)$' order by "Name"
