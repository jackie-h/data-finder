select concat('a', 'b') as "after", concat('z', 'a') as "before", concat('a', "root".name) as "column" from main.companies as "root" where "root".id = 1
