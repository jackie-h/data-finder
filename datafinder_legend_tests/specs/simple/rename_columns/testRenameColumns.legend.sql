select "persontable_0"."firstName" as "First Name", "persontable_0"."hello" as "Other" from (select "root".FIRSTNAME as "firstName", 'Hello' as "hello" from personTable as "root") as "persontable_0"
