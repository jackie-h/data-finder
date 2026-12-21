select "root".id as "Id" from main.companies as "root" where (('a_c' like 'a\_%' and not 'abc' like 'a\_%') and "root".id = 1)
