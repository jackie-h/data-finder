select "root".name as "employeeName" from hr.employees as "root" where ("root".name is distinct from Text'Bob') and ("root".name is distinct from Text'Dave') order by "employeeName"
