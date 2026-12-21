select "root".id as "Id" from main.companies as "root" where upper("root".name) ~ '^(?:AC.*E)$' order by "Id"
