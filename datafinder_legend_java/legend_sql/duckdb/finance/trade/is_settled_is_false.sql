select "root".sym as "Symbol" from trading.trades as "root" where "root".is_settled = false and "root".in_z <= TIMESTAMP '2021-06-01 12:00:00' and "root".out_z > TIMESTAMP '2021-06-01 12:00:00'
