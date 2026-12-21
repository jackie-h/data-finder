select count("employees_1".id) as "with_a_manager" from hr.employees as "root" left outer join hr.employees as "employees_1" on ("root".manager_id = "employees_1".id)
