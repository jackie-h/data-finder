select ("root".start_date + (INTERVAL '1 WEEKS' * -2)) as "Subtract Weeks Start Date" from hr.employees as "root" where "root".id = 1
