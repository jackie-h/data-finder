select "root".name as "Name" from main.companies as "root" where ("root".name not in (Text'Acme Corp', Text'Acme Industries', Text'Gamma LLC') OR "root".name is null) order by "Name"
