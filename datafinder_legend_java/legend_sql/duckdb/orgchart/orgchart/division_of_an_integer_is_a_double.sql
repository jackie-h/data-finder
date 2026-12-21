select "root".id as "Id", ((1.0 * "root".id) / 2) as "half", ((1.0 * 7) / "root".id) as "seven_over" from hr.employees as "root" order by "Id"
