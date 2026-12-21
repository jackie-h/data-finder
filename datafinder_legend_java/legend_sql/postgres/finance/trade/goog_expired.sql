select "root".sym as "Symbol" from trading.trades as "root" where "root".sym = Text'GOOG' and "root".in_z <= Timestamp'2023-12-01 12:00:00' and "root".out_z > Timestamp'2023-12-01 12:00:00'
