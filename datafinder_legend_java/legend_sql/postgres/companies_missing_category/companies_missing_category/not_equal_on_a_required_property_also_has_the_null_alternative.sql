select "root".id as "Id" from main.companies as "root" where ("root".name is distinct from Text'Acme Corp') order by "Id"
