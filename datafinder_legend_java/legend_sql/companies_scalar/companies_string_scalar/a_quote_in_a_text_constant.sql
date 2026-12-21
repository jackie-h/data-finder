select "root".id as "Id", Text'it''s' as "quoted", Text'''' as "a_quote", Text'it''s' as "Constant" from main.companies as "root" where "root".id < 3 order by "Id"
