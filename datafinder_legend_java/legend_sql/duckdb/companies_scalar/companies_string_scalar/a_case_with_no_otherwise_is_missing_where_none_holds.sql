select "root".id as "Id", case when "root".id > 13 then 1 else null end as "big" from main.companies as "root" order by "Id"
