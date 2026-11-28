select "root".FIRSTNAME as "first_name", char_length("root".FIRSTNAME) as "name_length", char_length("root".FIRSTNAME) * 2 as "double_name_length" from personTable as "root"
