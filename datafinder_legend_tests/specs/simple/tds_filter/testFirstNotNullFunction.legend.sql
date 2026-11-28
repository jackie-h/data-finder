select "root".FIRSTNAME as "firstName" from personTable as "root" where coalesce("root".FIRSTNAME, 'N/A') is distinct from 'N/A'
