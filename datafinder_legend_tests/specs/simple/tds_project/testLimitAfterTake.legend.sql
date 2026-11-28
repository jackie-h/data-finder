select top 5 "subselect"."age" as "age" from (select top 2 "root".AGE as "age" from personTable as "root" order by "age" asc) as "subselect"
