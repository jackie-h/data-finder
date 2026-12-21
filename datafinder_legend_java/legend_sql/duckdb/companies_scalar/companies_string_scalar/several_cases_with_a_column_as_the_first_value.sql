select "root".id as "Id", case when "root".id < 3 then "root".category when "root".id < 5 then 'mid' else 'high' end as "size" from main.companies as "root" order by "Id"
