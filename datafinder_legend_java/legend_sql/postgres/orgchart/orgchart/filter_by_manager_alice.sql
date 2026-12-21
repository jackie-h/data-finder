select "root".name as "Name" from hr.employees as "root" left outer join hr.employees as "employees_1" on ("root".manager_id = "employees_1".id) where "employees_1".name = Text'Alice' order by "Name"
