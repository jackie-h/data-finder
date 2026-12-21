select "root".id as "Id" from main.companies as "root" where not "root".name similar to '.*Corp' order by "Id"
