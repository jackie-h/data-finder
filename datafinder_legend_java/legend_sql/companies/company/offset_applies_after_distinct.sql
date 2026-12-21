select "subselect"."Category" as "Category" from (select distinct "root".category as "Category" from main.companies as "root" order by "Category" offset 1) as "subselect" limit 1
