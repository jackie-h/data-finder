select string_agg("companies_0"."_0", Text'/') as "Join Category" from (select "root".category as "_0", "root".id as "_o0" from main.companies as "root" order by "_o0") as "companies_0"
