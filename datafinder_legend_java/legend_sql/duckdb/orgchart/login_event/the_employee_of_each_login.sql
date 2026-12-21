select "root".id as "Id", "employees_0".name as "Employee Name" from hr.login_events as "root" left outer join hr.employees as "employees_0" on ("root".employee_id = "employees_0".id) order by "Id"
