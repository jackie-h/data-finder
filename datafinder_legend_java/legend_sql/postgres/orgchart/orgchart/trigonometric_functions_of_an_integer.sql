select "root".id as "Id", sin("root".id) as "sin", cos("root".id) as "cos", tan("root".id) as "tan", atan("root".id) as "atan", atan2("root".id,2) as "atan2" from hr.employees as "root" order by "Id"
