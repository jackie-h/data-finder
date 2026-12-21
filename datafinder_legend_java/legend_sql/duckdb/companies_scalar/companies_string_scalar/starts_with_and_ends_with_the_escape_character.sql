select "root".id as "Id", "root".name as "Name" from main.companies as "root" where ("root".name like '%ow!' or "root".name like '!%') order by "Id"
