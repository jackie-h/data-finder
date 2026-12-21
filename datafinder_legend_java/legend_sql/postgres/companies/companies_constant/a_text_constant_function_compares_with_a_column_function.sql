select "root".id as "Id" from main.companies as "root" where (upper(Text'Acme Corp') = upper("root".name) and "root".id = 1)
