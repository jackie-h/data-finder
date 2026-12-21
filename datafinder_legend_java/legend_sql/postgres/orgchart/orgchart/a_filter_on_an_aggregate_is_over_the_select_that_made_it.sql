select "subselect"."total" as "total" from (select sum("root".id) as "total" from hr.employees as "root") as "subselect" where "subselect"."total" > 5
