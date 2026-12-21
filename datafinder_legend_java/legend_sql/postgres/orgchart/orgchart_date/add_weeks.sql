select ("root".start_date + (INTERVAL '1 WEEKS' * 1)) as "Add Weeks Start Date" from hr.employees as "root" where "root".id = 2
