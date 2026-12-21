select "root".name as "Name" from main.companies as "root" where not "root".name ~ '^(?:Corp|Ltd)$' order by "Name"
