select min("root".price) as "Min Price" from trading.trades as "root" where "root".in_z <= Timestamp'2030-01-01 00:00:00' and "root".out_z > Timestamp'2030-01-01 00:00:00'
