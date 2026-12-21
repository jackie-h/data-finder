select "root".name as "employeeName" from hr.employees as "root" where "root".name is distinct from 'Bob' and "root".name is distinct from 'Dave' order by "employeeName"
