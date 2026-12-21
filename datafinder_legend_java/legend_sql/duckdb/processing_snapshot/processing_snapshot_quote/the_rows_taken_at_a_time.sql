select "root".symbol as "Symbol", "root".price as "Price" from mkt.quotes as "root" where "root".taken_at = TIMESTAMP '2024-01-01 09:00:00' order by "Symbol"
