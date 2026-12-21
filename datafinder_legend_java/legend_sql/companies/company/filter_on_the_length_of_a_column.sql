select "root".name as "Name" from main.companies as "root" where char_length("root".name) > 10 order by "Name"
