select "root".category as "Category", string_agg("root".name, Text',') as "Join Name" from main.companies as "root" group by 1 having string_agg("root".name, Text',') like '%Gamma%'
