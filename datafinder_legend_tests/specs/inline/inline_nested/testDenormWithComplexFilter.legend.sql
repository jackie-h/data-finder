select "root".BOND_DETAILS as "name", "root".ISSUER_ADDRESS_NAME as "c1" from PRODUCT_DENORM as "root" where "root".ISSUER_ADDRESS_NAME like '%i1' and "root".BOND_DETAILS like 'Bond%'
