select "root".id as "Id" from main.companies as "root" where ("root".name in (Text'O''Brien Ltd', Text'x') and "root".category in (Text'it''s', Text'Ab')) order by "Id"
