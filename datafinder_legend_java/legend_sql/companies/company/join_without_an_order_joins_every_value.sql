select "root".category as "Category", string_agg("root".name, Text',') as "Join Name" from main.companies as "root" where "root".category = Text'Manufacturing' group by 1
