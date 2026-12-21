select "root".category as "Category", string_agg("root".name,',') as "Join Name" from main.companies as "root" where "root".category = 'Manufacturing' group by 1
