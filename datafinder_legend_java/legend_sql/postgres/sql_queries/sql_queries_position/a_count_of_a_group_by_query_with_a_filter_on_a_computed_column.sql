select count(1) as "n" from (select sum("trades_1".qty) as "quantity" from org.trades as "trades_1" group by "trades_1".gsn) as "root" where "root"."quantity" > 5
