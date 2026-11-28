select "root".settlementDateTime as "Date", extract(day from "root".settlementDateTime) as "Settlement Day Of Month" from tradeTable as "root" where "root".ID = 9
