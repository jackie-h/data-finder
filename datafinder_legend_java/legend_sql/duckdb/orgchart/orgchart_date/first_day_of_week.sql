select date_add("root".start_date, to_days(cast(-(isodow("root".start_date)-1) as integer))) as "First Day Of Week Start Date" from hr.employees as "root" where "root".id = 1
