select "subselect"."Id" as "Id" from (select "root".id as "Id" from main.companies as "root" order by "Id" offset 0) as "subselect" limit 2
