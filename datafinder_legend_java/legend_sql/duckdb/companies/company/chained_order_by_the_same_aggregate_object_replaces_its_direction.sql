select "root".category as "Category", count("root".id) as "n" from main.companies as "root" group by 1 order by "n" desc nulls first,"n","Category"
