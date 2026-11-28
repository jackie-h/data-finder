select "root".ACC_NUM as "acctNum", "root".GSN as "gsn", sum("root".QTY) as "quantity" from TRADE as "root" where "root".GSN = 'YU2EF5' group by "root".ACC_NUM, "root".PRODUCT_ID, "root".GSN
