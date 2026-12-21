select "root".id as "Id" from main.companies as "root" where ((not 'abc' similar to '^b' and 'abc' similar to 'b') and "root".id = 1)
