select "root".id as "Id", "root".category as "Category" from main.companies as "root" where "root".category is not null order by "Id"
