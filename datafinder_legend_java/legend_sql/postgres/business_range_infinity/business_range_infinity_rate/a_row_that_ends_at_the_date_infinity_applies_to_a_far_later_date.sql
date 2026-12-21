select "root".code as "Code", "root".amount as "Amount" from ranged.rates as "root" where "root".from_z <= Date'2999-01-01' and "root".thru_z > Date'2999-01-01' order by "Code"
