select "root".id as "Id", repeat("root".category, 3) as "Repeat Category" from main.companies as "root" order by "Id"
