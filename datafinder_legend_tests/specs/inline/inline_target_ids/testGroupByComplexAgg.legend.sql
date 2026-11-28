select "root".HOLDER as "c1", sum(case when "root".HOLDER like 'holder3%' then cast(5.0 as float) else cast(1.0 as float) end) as "sum" from PRODUCT_DENORM as "root" group by "c1"
