select "root".id as "Id" from main.companies as "root" where ("root".category is distinct from 'Finance' and "root".id < 3) order by "Id"
