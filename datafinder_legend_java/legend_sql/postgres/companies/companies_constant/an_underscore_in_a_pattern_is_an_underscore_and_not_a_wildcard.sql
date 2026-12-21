select "root".id as "Id" from main.companies as "root" where ((Text'a_c' like 'a\_%' and not Text'abc' like 'a\_%') and "root".id = 1)
