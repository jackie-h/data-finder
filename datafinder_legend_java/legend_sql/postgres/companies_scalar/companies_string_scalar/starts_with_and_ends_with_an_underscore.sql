select "root".id as "Id", "root".name as "Name" from main.companies as "root" where ("root".name like 'a\_%' or "root".name like '%\_b') order by "Id"
