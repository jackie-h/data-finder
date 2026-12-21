select "root".code as "Code", "root".amount as "Amount" from org.rates as "root" where ("root".amount > 0) and "root".from_z <= DATE '2023-01-01' and "root".thru_z > DATE '2023-01-01'
