select sum("root".id) as "total", count("root".id) as "n" from hr.employees as "root" where "root".id > 1
