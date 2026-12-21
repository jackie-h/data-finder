select "root".id as "Id" from main.companies as "root" where not ("root".category is not null and "root".category like 'Tech%') order by "Id"
