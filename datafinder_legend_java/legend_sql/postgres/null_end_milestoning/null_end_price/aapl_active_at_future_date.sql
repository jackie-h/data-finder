select "root".sym as "Symbol" from mkt.prices as "root" where "root".sym = Text'AAPL' and "root".in_z <= Timestamp'2099-01-01 00:00:00' and "root".out_z > Timestamp'2099-01-01 00:00:00'
