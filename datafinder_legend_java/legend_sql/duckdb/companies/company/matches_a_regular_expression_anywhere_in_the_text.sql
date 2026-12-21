select "root".name as "Name" from main.companies as "root" where "root".name similar to '^(Acme|Beta) .*p$' order by "Name"
