select "root".id as "Id" from main.companies as "root" where (Text'Customer X Complaints' ~ '^(?:X.*Compl)$' and "root".id = 1)
