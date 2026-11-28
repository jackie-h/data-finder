select "subselect"."age" as "age" from (select top 3 "root".AGE as "age" from personTable as "root" order by "age" asc) as "subselect" where "subselect"."age" > 25
