select "root".sym as "Symbol" from trading.trades as "root" where "root".is_settled = true and "root".in_z <= TIMESTAMP '2023-12-01 12:00:00' and "root".out_z > TIMESTAMP '2023-12-01 12:00:00'
