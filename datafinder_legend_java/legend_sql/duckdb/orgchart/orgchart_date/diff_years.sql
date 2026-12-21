select datediff('year',"root".start_date,DATE '2026-03-01') as "Diff Years Start Date" from hr.employees as "root" where "root".id = 3
