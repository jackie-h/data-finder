select "root".id as "Id" from main.companies as "root" where ("root".name = 'ab' or not "root".name like '%b%') order by "Id"
