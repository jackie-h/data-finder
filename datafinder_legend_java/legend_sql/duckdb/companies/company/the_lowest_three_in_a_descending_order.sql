select "subselect"."Id" as "Id" from (select "root".id as "Id" from main.companies as "root" order by "Id" limit 3) as "subselect" order by "Id" desc nulls first
