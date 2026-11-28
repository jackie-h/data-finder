select "root".BOND_DETAILS as "name", "root".ISSUER as "issuer", "root".HOLDER as "holder" from PRODUCT_DENORM as "root" where "root".HOLDER like 'holder3%' and "root".BOND_DETAILS like 'Super%'
