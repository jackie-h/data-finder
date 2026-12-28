select "root".id as "Id" from hr.employees as "root" where ("root".start_date not in (DATE '2019-12-31', DATE '2023-07-14') OR "root".start_date is null) order by "Id"
