select "root".id as "Id" from hr.levels as "root" where "root".band is not null and "root".in_z <= TIMESTAMP '2024-06-01 00:00:00' and "root".out_z > TIMESTAMP '2024-06-01 00:00:00' order by "Id"
