select "root".id as "Id" from main.companies as "root" where (not "root".name like '%a\_b%' and not "root".name like '%!') order by "Id"
