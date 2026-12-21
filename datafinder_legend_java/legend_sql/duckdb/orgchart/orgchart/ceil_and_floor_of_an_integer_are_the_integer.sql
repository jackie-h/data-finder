select "root".id as "Id", ceiling("root".id) as "ceil", cast(floor("root".id) as INTEGER) as "floor" from hr.employees as "root" order by "Id"
