select "root".id as "Id", case when "root".category = 'it''s' then 'it''s' else 'don''t' end as "which" from main.companies as "root" where "root".id in (4, 8) order by "Id"
