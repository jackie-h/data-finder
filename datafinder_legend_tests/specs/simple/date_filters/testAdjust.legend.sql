select "root".tradeDate as "date" from tradeTable as "root" where "root".tradeDate = dateadd(day, 1, DATE'2014-11-30')
