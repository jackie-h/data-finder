select "root".id as "Id" from main.companies as "root" where (('50% off' like '%50\%%' and not '50 percent' like '%50\%%') and "root".id = 1)
