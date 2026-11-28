select "root".settlementDateTime as "date" from tradeTable as "root" where "root".settlementDateTime is not null and "root".settlementDateTime > TIMESTAMP'2014-12-04 15:22:24'
