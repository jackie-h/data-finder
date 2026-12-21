select count(distinct("root".category)) as "Count Distinct Category" from main.companies as "root" where "root".name like 'Acme%'
