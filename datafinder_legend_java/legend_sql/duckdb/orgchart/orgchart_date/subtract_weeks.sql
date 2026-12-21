select date_add("root".start_date,to_weeks(-2)) as "Subtract Weeks Start Date" from hr.employees as "root" where "root".id = 1
