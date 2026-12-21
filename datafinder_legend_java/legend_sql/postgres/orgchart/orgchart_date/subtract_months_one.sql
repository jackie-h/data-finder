select ("root".start_date + (INTERVAL '1 MONTHS' * -1)) as "Subtract Months Start Date" from hr.employees as "root" where "root".id = 2
