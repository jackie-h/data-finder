select char_length("root".name) as "size", "root".name as "employeeName" from hr.employees as "root" order by "size","employeeName"
