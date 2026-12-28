select "root".id as "Id" from hr.employees as "root" where date_add("root".start_date,to_days(1)) in (DATE '2020-01-01', DATE '2023-07-15') order by "Id"
