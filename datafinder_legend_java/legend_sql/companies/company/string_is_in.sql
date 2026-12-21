select "root".name as "Name" from main.companies as "root" where "root".name in (Text'Acme Corp', Text'Gamma LLC') order by "Name"
