select "root".BOND_TYPE as "Bond Type", sum(case when "root".BOND_TYPE like '5%' then cast(5.0 as float) else cast(1.0 as float) end) as "sum" from PRODUCT_DENORM as "root" group by "Bond Type"
