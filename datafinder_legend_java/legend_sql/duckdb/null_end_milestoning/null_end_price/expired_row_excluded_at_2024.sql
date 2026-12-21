select "root".sym as "Symbol" from mkt.prices as "root" where "root".sym = 'GOOG' and "root".in_z <= TIMESTAMP '2024-06-01 12:00:00' and "root".out_z > TIMESTAMP '2024-06-01 12:00:00'
