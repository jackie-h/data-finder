select "root".tradeDate as "date" from tradeTable as "root" where cast(cast(date_trunc('year', "root".tradeDate) as timestamp) as date) = DATE'2017-01-01'
