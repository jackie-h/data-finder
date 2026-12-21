select "root".id as "Id" from main.companies as "root" where not "root".name ~ '^(?:.*Corp)$' order by "Id"
