select "root".PRODUCT_NAME as "name", "root".BOND_TYPE as "type" from PRODUCT_DENORM as "root" where "root".BOND_TYPE like '5%' and "root".BOND_DETAILS like 'Bond%'
