select date_part('week', "root".in_z) as "Week Of Year Valid From" from trading.trades as "root" where "root".in_z <= Timestamp'2023-12-01 12:00:00' and "root".out_z > Timestamp'2023-12-01 12:00:00'
