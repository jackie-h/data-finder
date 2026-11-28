SELECT CAST(t0.trade_date + INTERVAL '7' DAY AS DATE) AS "Add Weeks Trade Date" FROM main.positions AS t0 WHERE t0.id = 1
