select "root".category as "Category", count(1) as "Count" from main.companies as "root" group by 1 having count(1) > 1 order by "Category"
