select "root".code as "Code", "root".amount as "Amount" from mkt.rates as "root" where "root".from_z <= DATE '2020-06-01' and "root".thru_z > DATE '2020-06-01' order by "Code"
