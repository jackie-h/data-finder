select "root".name as "Name" from main.companies as "root" where ("root".category is not null and "root".category like 'Fin%') order by "Name"
