select ("root".start_date + (INTERVAL '1 MICROSECONDS' * -432000000000)) as "Expression" from hr.employees as "root" where "root".id = 3
