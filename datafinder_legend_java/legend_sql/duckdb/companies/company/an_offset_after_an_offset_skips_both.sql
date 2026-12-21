select "subselect"."Id" as "Id" from (select "root".id as "Id" from main.companies as "root" order by "Id" offset 2) as "subselect" offset 1
