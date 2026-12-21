select "root".id as "Id" from hr.employees as "root" where cast(dayname("root".start_date) as varchar) = 'Saturday'
