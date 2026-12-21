select "subselect"."Id" as "Id" from (select "root".id as "Id" from main.companies as "root" order by "Id" limit 2) as "subselect" limit 5
