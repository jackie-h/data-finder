select "root".id as "Id" from main.companies as "root" where ("root".id > 3 and ("root".category is distinct from Text'Technology')) order by "Id"
