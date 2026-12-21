select "root".category as "Category", sum("root".id) as "total" from main.companies as "root" group by 1 having ("root".category is distinct from Text'Finance') order by "total"
