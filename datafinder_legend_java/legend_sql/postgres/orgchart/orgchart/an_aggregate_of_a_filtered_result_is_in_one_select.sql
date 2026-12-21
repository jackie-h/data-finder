select "root".id < 3 as "small", sum("root".id) as "total" from hr.employees as "root" where ("root".name is distinct from Text'Dave') group by 1 order by "small"
