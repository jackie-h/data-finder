select "root".FIRSTNAME as "firstName", listagg("root".LASTNAME, '*') as "lastNames" from personTable as "root" group by "firstName"
