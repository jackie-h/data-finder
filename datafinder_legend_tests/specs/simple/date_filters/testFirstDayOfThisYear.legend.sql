select "root".tradeDate as "date" from tradeTable as "root" where "root".tradeDate = cast(cast(date_trunc('year', now()) as timestamp) as date)
