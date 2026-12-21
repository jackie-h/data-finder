select "root".id as "Id" from hr.employees as "root" where "root".start_date = date_add(DATE '2020-02-28',to_days(1))
