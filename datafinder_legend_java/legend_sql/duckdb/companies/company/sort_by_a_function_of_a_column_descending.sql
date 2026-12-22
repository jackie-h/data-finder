select "companies_0"."Id" as "Id" from (select "root".id as "Id", upper("root".name) as "_s0" from main.companies as "root" order by "_s0" desc nulls first) as "companies_0"
