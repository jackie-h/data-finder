select "root".name as "Name" from main.companies as "root" where upper("root".name) like 'ACME%' order by "Name"
