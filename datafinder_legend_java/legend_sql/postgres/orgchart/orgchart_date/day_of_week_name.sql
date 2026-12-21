select cast(to_char("root".start_date, 'FMDay') as varchar) as "Day Of Week Name Start Date" from hr.employees as "root" where "root".id = 2
