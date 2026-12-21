select "root".code as "Code", "root".amount as "Amount" from mkt.rates as "root" where "root".from_z <= DATE '2099-01-01' and "root".thru_z > DATE '2099-01-01'
