select "root".tradeDate as "date" from tradeTable as "root" where cast(cast(date_trunc('quarter', "root".tradeDate) as timestamp) as date) = DATE'2017-04-01'
