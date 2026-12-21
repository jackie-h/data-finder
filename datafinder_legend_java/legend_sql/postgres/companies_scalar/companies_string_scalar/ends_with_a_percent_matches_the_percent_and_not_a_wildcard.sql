select "root".id as "Id", "root".name as "Name" from main.companies as "root" where ("root".category = Text'Percent' and "root".name like '%0\%') order by "Id"
