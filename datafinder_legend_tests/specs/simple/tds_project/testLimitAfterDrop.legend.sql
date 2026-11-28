select top 5 "subselect"."age" as "age" from (select "root".AGE as "age" from personTable as "root" order by "age" asc offset 2 rows) as "subselect"
