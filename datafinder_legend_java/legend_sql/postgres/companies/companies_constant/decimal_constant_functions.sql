select abs(-cast(1.5 as DECIMAL(32, 16))) as "abs", round((cast(1.2345 as DECIMAL(32, 16)))::numeric, 2) as "round" from main.companies as "root" where "root".id = 1
