select "root".id as "Id" from main.companies as "root" where (('Hello' like '%ell%' and 'Hello' similar to '^H.*o$') and "root".id = 1)
