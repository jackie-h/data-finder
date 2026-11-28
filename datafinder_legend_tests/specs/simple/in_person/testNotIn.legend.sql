select "root".LASTNAME as "lastName" from personTable as "root" where not "root".FIRSTNAME in ('John', 'Peter') or "root".FIRSTNAME is null
