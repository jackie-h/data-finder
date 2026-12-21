select substring("root".name, -4, char_length("root".name)) as "Substring Name" from main.companies as "root" where "root".id = 2
