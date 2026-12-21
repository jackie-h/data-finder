select "root".name as "employeeName", length("root".name) as "size" from hr.employees as "root" where (length("root".name) > 4 and "root".name is distinct from 'Alice') order by "employeeName"
