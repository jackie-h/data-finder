select "root".id as "Id", concat("root".name, Text'it''s') as "with_a_quote" from main.companies as "root" where "root".id > 1 order by "Id"
