select avg(1.0 * "root".price) as "Average Price" from trading.trades as "root" where "root".in_z <= TIMESTAMP '2030-01-01 00:00:00' and "root".out_z > TIMESTAMP '2030-01-01 00:00:00'
