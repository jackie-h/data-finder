select "root".first_name as "First Name" from hr.employees as "root" where ("root".department is not null and "root".department like 'Eng%') order by "First Name"
