select "subselect"."age" as "age" from (select top 3 "root".AGE as "age" from personTable as "root") as "subselect" where "subselect"."age" > 25 order by "age" asc
