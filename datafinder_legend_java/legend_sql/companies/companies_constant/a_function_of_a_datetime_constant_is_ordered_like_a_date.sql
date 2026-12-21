select "root".id as "Id" from main.companies as "root" where ((Timestamp'2016-08-10 08:55:30' + (INTERVAL '1 DAYS' * 1)) > Timestamp'2016-08-10 08:55:30' and "root".id = 1)
