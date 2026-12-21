select "subselect"."Name" as "Name" from (select "root".name as "Name" from main.companies as "root" order by "Name" offset 1) as "subselect" limit 2
