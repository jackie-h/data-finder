select datediff('day',"root".start_date,DATE '2020-01-10') as "Diff Days Start Date" from hr.employees as "root" where "root".id = 1
