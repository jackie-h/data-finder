select "root".id as "Id", "root".id in (1, 2) as "low", "root".category is null as "no category" from main.companies as "root" order by "Id"
