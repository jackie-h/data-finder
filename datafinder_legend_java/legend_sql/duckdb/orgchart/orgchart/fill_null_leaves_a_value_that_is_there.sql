select case when "root".name is null then 'nobody' else "root".name end as "Fill Null Name" from hr.employees as "root" where "root".name = 'Bob'
