select "root".name as "employeeName" from hr.employees as "root" where "root".name is distinct from 'Bob' order by "employeeName"
