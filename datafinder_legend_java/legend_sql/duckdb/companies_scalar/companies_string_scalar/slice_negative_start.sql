select substring("root".name, -4, length("root".name)) as "Right Name" from main.companies as "root" where "root".id = 2
