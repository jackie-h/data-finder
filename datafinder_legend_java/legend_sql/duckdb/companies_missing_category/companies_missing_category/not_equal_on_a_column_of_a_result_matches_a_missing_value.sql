select "root".id as "Id", "root".category as "category" from main.companies as "root" where "root".category is distinct from 'Finance' order by "Id"
