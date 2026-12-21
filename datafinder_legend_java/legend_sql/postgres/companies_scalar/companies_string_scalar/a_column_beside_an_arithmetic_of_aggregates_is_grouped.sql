select "root".category as "Category", ((1.0 * sum("root".id)) / count("root".id)) as "mean" from main.companies as "root" where "root".id in (9, 10, 11, 12) group by 1 order by "Category"
