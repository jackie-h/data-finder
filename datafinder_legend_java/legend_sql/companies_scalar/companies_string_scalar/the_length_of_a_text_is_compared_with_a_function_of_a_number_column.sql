select "root".id as "Id" from main.companies as "root" where char_length("root".name) > abs("root".id) order by "Id"
