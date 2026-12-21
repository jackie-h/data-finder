select "root".id as "Id" from hr.employees as "root" where cast(to_char("root".start_date, 'FMDay') as varchar) = Text'Saturday'
