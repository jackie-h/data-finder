select "root".FIRSTNAME as "firstName", coalesce("root".FIRSTNAME, 'N/A') as "first" from personTable as "root"
