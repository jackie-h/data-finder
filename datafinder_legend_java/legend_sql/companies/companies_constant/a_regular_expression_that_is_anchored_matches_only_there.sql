select "root".id as "Id" from main.companies as "root" where ((not Text'abc' ~ '^(?:^b)$' and Text'abc' ~ '^(?:b)$') and "root".id = 1)
