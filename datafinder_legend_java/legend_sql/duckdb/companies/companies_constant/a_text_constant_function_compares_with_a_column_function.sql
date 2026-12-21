select "root".id as "Id" from main.companies as "root" where (upper('Acme Corp') = upper("root".name) and "root".id = 1)
