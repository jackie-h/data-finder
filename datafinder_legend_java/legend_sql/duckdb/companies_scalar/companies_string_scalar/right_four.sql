select substring("root".name, ((length("root".name) - 4) + 1)) as "Right Name" from main.companies as "root" where "root".id = 2
