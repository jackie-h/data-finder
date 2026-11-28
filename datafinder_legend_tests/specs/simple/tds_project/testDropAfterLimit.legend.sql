select "subselect"."age" as "age" from (select top 5 "root".AGE as "age" from personTable as "root" order by "age" asc) as "subselect" offset 2 rows
