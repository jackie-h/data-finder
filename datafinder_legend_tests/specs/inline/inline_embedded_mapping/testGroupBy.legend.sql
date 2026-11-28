select "root".BOND_TYPE as "Bond Type", sum(case when "root".MARKET_NAME = 'LSE' then cast(5.0 as float) else cast(1.0 as float) end) as "Profit" from PRODUCT_DENORM as "root" group by "Bond Type"
