select "root".FIRSTNAME as "first", "root".LASTNAME as "last" from personTable as "root" where ("root".LASTNAME = 'Johnson' or "root".LASTNAME = 'Hill') and "root".FIRSTNAME = 'John'
