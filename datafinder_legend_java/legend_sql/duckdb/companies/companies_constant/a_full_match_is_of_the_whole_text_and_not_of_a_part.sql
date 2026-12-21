select "root".id as "Id" from main.companies as "root" where ((not 'Customer X Complaints' similar to 'X.*Compl' and 'Customer X Complaints' similar to '.*X.*Compl.*') and "root".id = 1)
