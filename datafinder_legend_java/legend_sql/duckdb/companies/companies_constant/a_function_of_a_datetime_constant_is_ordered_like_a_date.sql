select "root".id as "Id" from main.companies as "root" where (date_add(TIMESTAMP '2016-08-10 08:55:30',to_days(1)) > TIMESTAMP '2016-08-10 08:55:30' and "root".id = 1)
