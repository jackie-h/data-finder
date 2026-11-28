select "root".ACC_NUM as "acctNum", "root".GSN as "gsn", sum("root".QTY) as "quantity" from TRADE as "root" group by "root".ACC_NUM, "root".PRODUCT_ID, "root".GSN
