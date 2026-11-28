select "root".LASTNAME as "lastName", concat("root".FIRSTNAME, '|', "root".LASTNAME) as "fullName" from personTable as "root"
