select "root".id as "Id" from main.companies as "root" where not ("root".category = 'Finance' and "root".id < 5) order by "Id"
