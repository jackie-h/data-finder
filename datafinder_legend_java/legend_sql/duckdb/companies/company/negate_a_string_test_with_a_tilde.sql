select "root".name as "Name" from main.companies as "root" where not "root".name like 'Acme%' order by "Name"
