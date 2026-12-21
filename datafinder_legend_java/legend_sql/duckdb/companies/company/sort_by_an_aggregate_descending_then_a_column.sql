select "root".category as "Category", count("root".id) as "Count Id" from main.companies as "root" group by 1 order by "Count Id" desc nulls first,"Category"
