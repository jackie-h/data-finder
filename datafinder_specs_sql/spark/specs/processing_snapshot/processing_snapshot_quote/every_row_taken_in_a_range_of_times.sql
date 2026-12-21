SELECT t0.symbol AS `Symbol`, t0.price AS `Price` FROM mkt.quotes AS t0 WHERE t0.taken_at >= '2024-01-01 09:00:00' AND t0.taken_at <= '2024-01-02 09:00:00' ORDER BY t0.symbol ASC, t0.price ASC
