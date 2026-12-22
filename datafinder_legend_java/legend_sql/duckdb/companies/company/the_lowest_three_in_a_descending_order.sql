select "subselect"."id" as "id" from (select "root".id as "id" from main.companies as "root" order by "id" limit 3) as "subselect" order by "id" desc nulls first
