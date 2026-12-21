select "root".id as "Id" from main.companies as "root" where (('wow!' like '%w!' and not 'wow' like '%w!') and "root".id = 1)
