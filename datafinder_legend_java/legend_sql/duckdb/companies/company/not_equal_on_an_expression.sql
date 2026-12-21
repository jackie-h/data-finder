select "root".id as "Id" from main.companies as "root" where lower("root".name) is distinct from 'acme corp' order by "Id" limit 2
