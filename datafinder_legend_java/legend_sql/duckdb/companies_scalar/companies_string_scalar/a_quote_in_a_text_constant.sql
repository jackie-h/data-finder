select "root".id as "Id", 'it''s' as "quoted", '''' as "a_quote", 'it''s' as "Constant" from main.companies as "root" where "root".id < 3 order by "Id"
