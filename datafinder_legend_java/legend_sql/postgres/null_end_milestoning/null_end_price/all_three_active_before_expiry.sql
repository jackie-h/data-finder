select "root".sym as "Symbol" from mkt.prices as "root" where "root".in_z <= Timestamp'2021-06-01 12:00:00' and "root".out_z > Timestamp'2021-06-01 12:00:00' order by "Symbol"
