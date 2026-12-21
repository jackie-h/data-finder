select "root".sym as "Symbol" from trading.trades as "root" where "root".price = 36.0 and "root".in_z <= TIMESTAMP '2030-01-01 00:00:00' and "root".out_z > TIMESTAMP '2030-01-01 00:00:00'
