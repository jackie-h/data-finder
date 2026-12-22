select substring("root".name, (-4 + 1), (char_length("root".name) - -4)) as "Right Name" from main.companies as "root" where "root".id = 2
