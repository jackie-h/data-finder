select "root".HOLDER_ADDRESS_NAME as "c1", sum(case when "root".BOND_TYPE = '5 years' then cast(5.0 as float) else cast(1.0 as float) end) as "c2" from PRODUCT_DENORM as "root" group by "c1"
