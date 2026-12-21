select "root".id as "Id" from main.companies as "root" where ("root".category is not null and "root".category like 'Tech%') order by "Id"
