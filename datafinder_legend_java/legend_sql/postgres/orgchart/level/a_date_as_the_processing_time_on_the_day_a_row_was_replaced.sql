select "root".id as "Id", "root".level as "Level", "root".band as "Band" from hr.levels as "root" where "root".in_z <= Date'2024-01-01' and "root".out_z > Date'2024-01-01' order by "Id"
