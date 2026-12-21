select case when "root".name is null then Text'nobody' else "root".name end as "Fill Null Name" from hr.employees as "root" where "root".name = Text'Bob'
