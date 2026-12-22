select "root".id as "Id" from main.companies as "root" where substring("root".name, 1, 4) in (Text'beta', Text'Hell') order by "Id"
