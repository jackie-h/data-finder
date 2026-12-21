select "root".category as "Category", sum(case when "root".category = Text'Technology' then 5.0 else 1.0 end) as "Profit" from main.companies as "root" group by 1 order by "Category"
