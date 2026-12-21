select "root".id as "Id" from main.companies as "root" where (substring("root".name, 0, 4) not in (Text'beta', Text'Hell') OR substring("root".name, 0, 4) is null) order by "Id"
