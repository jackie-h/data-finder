select formatdatetime("root".tradeDate, 'EEEE') as "Day Of Week Name" from tradeTable as "root" where formatdatetime("root".tradeDate, 'EEEE') is distinct from 'Monday'
