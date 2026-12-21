select "root".name as "Name" from main.companies as "root" where ("root".name not in ('Acme Corp', 'Acme Industries', 'Gamma LLC') OR "root".name is null) order by "Name"
