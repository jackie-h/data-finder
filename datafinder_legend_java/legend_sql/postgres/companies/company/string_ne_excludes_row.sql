select count(1) as "Count" from main.companies as "root" where ("root".name is distinct from Text'Acme Corp')
