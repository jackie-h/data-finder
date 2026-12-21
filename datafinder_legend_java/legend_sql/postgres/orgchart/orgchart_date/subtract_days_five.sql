select ("root".start_date + (INTERVAL '1 DAYS' * -5)) as "Subtract Days Start Date" from hr.employees as "root" where "root".id = 3
