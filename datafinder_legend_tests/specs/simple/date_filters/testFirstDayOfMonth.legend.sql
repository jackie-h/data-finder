select "root".tradeDate as "date" from tradeTable as "root" where cast(cast(date_trunc('month', "root".tradeDate) as timestamp) as date) = DATE'2017-02-01'
