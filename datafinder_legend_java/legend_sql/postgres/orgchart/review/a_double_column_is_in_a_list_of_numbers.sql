select "root".id as "Id" from hr.reviews as "root" where "root".rating in (1.5, 4) and "root".in_z <= Timestamp'2024-06-01 00:00:00' and "root".out_z > Timestamp'2024-06-01 00:00:00' order by "Id"
