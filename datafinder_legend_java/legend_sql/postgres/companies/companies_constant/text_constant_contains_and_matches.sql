select "root".id as "Id" from main.companies as "root" where ((Text'Hello' like '%ell%' and Text'Hello' ~ '^(?:^H.*o$)$') and "root".id = 1)
