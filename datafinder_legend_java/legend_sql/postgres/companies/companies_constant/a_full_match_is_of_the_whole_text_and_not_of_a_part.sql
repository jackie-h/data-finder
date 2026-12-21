select "root".id as "Id" from main.companies as "root" where ((not Text'Customer X Complaints' ~ '^(?:X.*Compl)$' and Text'Customer X Complaints' ~ '^(?:.*X.*Compl.*)$') and "root".id = 1)
