select top 100 "subselect"."age" as "age" from (select "root".AGE as "age" from personTable as "root" order by "age" asc offset 1 rows fetch next 2 rows only) as "subselect"
