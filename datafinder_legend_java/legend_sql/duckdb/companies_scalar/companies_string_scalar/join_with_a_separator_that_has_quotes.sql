select string_agg("companies_0"."_0",''', ''') as "names" from (select "root".name as "_0", "root".id as "_o0" from main.companies as "root" where "root".id in (4, 8) order by "_o0") as "companies_0"
