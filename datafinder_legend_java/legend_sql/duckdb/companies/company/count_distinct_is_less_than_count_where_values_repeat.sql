select count("root".category) as "Category Count", count(distinct("root".category)) as "Category Count Distinct" from main.companies as "root"
