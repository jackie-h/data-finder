select "root".id as "Id", "root".category = Text'Finance' as "finance", ("root".category is distinct from Text'Finance') as "not finance" from main.companies as "root" order by "Id"
