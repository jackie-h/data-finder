select "root".id as "Id" from main.companies as "root" where ((Text'wow!' like '%w!' and not Text'wow' like '%w!') and "root".id = 1)
