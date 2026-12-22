select distinct "subselect"."category" as "category" from (select "root".category as "category" from main.companies as "root" order by "category" offset 1) as "subselect" order by "category"
