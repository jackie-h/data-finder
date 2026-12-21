select "root".name as "Name" from main.companies as "root" where not "root".name similar to 'Acme .*' order by "Name"
