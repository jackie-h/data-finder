select ("root".start_date + (INTERVAL '1 YEARS' * -1)) as "Subtract Years Start Date" from hr.employees as "root" where "root".id = 2
