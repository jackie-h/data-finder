select "root".symbol as "Symbol", "root".price as "Price" from mkt.quotes as "root" where "root".taken_at = Timestamp'2024-01-02 09:00:00'
