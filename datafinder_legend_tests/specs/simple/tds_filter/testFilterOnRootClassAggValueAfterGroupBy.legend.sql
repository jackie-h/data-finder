select "root".AGE as "age", listagg("root".FIRSTNAME, ',') as "firstNamesWithSameAge" from personTable as "root" group by "age" having listagg("root".FIRSTNAME, ',') like '%John%'
