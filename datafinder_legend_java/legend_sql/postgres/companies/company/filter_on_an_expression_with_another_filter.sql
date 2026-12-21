select "root".id as "Id" from main.companies as "root" where (upper("root".name) = Text'DELTA LTD' or ("root".id * 1) = 1) order by "Id"
