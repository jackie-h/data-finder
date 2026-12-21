select "root".id as "Id", case when "root".category is null then Text'it''s' else "root".category end as "category_or_default" from main.companies as "root" order by "Id"
