select "root".code as "Code", "root".amount as "Amount" from mkt.rates as "root" where "root".code = Text'AAA' and "root".from_z <= Date'2021-01-01' and "root".thru_z > Date'2021-01-01'
