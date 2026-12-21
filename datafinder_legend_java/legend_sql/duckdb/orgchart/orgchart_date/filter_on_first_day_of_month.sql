select "root".id as "Id" from hr.employees as "root" where date_trunc('month', "root".start_date) = DATE '2020-02-01'
