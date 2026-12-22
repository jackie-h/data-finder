select "root".id as "Id" from main.companies as "root" where substring("root".name, 1, 4) in ('beta', 'Hell') order by "Id"
