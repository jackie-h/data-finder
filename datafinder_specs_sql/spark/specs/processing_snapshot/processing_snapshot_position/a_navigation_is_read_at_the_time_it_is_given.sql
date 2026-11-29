SELECT t0.id AS `Id`, t1.price AS `Quotes Price` FROM mkt.positions AS t0 LEFT OUTER JOIN mkt.quotes AS t1 ON (t0.symbol = t1.symbol AND t1.taken_at = '2024-01-01 09:00:00') ORDER BY t0.id ASC
