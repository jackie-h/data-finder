select ("root".price + 2) as "Expression" from trading.trades as "root" where "root".sym = 'GOOG' and "root".in_z <= TIMESTAMP '2030-01-01 00:00:00' and "root".out_z > TIMESTAMP '2030-01-01 00:00:00'
