select "root".id as "Id" from main.companies as "root" where substring("root".name, 0, 4) in ('beta', 'Hell') order by "Id"
