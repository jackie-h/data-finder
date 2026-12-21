select "root".id as "id", "root".id > 2 as "big", "root".id > 2 = Boolean'true' as "listed" from hr.employees as "root" order by "id"
