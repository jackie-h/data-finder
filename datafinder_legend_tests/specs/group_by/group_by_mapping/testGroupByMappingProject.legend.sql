select "root".GSN as "gsn", sum("root".QTY) as "quantity" from TRADE as "root" group by "root".ACC_NUM, "root".PRODUCT_ID, "root".GSN order by "gsn" asc
