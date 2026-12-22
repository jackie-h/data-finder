select "root".category as "Category", count("root".id) as "Id Count" from main.companies as "root" group by 1 order by "Id Count" desc nulls first,"Category"
