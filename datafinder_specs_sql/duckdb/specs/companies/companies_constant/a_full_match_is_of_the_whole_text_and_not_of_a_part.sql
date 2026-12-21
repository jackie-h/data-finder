SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE NOT (REGEXP_MATCHES('Customer X Complaints', '^(X.*Compl)$')) AND REGEXP_MATCHES('Customer X Complaints', '^(.*X.*Compl.*)$') AND t0.id = 1
