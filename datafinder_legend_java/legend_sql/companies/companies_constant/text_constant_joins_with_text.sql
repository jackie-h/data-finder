select concat(Text'a', Text'b') as "after", concat(Text'z', Text'a') as "before", concat(Text'a', "root".name) as "column" from main.companies as "root" where "root".id = 1
