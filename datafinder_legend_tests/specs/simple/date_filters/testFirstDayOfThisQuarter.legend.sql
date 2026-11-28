select "root".tradeDate as "date" from tradeTable as "root" where "root".tradeDate = cast(cast(date_trunc('quarter', now()) as timestamp) as date)
