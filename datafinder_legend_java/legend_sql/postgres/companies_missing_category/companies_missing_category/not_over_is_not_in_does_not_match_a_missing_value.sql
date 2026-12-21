select "root".id as "Id" from main.companies as "root" where not (("root".category is distinct from Text'Finance')) order by "Id"
