select cast(dayname("root".start_date) as varchar) as "Day Of Week Name Start Date" from hr.employees as "root" where "root".id = 2
