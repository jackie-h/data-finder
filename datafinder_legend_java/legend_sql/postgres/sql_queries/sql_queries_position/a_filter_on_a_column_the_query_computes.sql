select "root".gsn as "Gsn" from (select "trades_1".gsn as gsn, sum("trades_1".qty) as "quantity" from org.trades as "trades_1" group by "trades_1".gsn) as "root" where "root"."quantity" > 5
