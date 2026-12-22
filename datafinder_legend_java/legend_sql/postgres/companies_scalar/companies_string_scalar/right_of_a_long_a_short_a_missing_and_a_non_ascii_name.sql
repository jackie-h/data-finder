select "root".id as "Id", substring("root".name, ((char_length("root".name) - 4) + 1)) as "Right Name" from main.companies as "root" where "root".id in (2, 3, 5, 6, 7) order by "Id"
