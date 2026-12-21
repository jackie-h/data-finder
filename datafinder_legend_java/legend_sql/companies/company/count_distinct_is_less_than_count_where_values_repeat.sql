select count("root".category) as "Count Category", count(distinct("root".category)) as "Count Distinct Category" from main.companies as "root"
