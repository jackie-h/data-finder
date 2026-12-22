select count(distinct("root".category)) as "Category Count Distinct" from main.companies as "root" where "root".name like 'Acme%'
