select "root".category as "Category", count(distinct("root".name)) as "Name Count Distinct" from main.companies as "root" group by 1 order by "Category"
