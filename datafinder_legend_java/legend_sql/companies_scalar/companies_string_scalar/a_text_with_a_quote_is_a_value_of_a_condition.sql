select "root".id as "Id", case when "root".category = Text'it''s' then Text'it''s' else Text'don''t' end as "which" from main.companies as "root" where "root".id in (4, 8) order by "Id"
