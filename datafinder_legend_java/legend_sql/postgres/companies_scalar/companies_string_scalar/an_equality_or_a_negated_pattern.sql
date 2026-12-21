select "root".id as "Id" from main.companies as "root" where ("root".name = Text'ab' or not "root".name like '%b%') order by "Id"
