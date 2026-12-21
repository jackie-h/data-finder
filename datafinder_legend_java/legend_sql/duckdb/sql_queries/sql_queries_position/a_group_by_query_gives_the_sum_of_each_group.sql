select "root".gsn as "Gsn", sum("root".qty) as "Quantity" from org.trades as "root" group by "root".gsn order by "Gsn"
