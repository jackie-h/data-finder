select "root".id as "Id" from main.companies as "root" where not ("root".category is distinct from 'Finance') order by "Id"
