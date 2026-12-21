select "root".id as "Id", ("root".category = Text'Finance' or "root".name like 'Acme%') as "Expression" from main.companies as "root" order by "Id"
