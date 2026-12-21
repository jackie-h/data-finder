select "root".category as "Category", count(distinct("root".name)) = count("root".name) as "all distinct" from main.companies as "root" group by 1 order by "Category"
