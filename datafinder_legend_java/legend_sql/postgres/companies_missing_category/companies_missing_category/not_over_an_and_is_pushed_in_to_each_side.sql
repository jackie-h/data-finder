select "root".id as "Id" from main.companies as "root" where not ("root".category = Text'Finance' and "root".id < 5) order by "Id"
