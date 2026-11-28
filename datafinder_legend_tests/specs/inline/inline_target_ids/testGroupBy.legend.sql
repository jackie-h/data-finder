select "root".HOLDER as "holder", sum(case when "root".BOND_TYPE = '5 years' then cast(5.0 as float) else cast(1.0 as float) end) as "Profit" from PRODUCT_DENORM as "root" group by "holder"
