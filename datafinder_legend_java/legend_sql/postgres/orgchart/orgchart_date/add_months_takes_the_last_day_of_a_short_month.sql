select ("root".start_date + (INTERVAL '1 MONTHS' * 2)) as "Add Months Start Date" from hr.employees as "root" where "root".id = 1
