select distinct "root".category as "Category" from main.companies as "root" where "root".name like 'Acme%' order by "Category"
