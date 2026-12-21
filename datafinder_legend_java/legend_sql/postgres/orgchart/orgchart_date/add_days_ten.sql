select ("root".start_date + (INTERVAL '1 DAYS' * 10)) as "Add Days Start Date" from hr.employees as "root" where "root".id = 1
