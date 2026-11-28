select "persontable_0"."firstName" as "firstName" from (select distinct "root".FIRSTNAME as "firstName", 'Hello' as "Hello" from personTable as "root" order by "firstName" asc) as "persontable_0"
