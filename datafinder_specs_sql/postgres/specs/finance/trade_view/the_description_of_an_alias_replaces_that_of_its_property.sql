CREATE SCHEMA IF NOT EXISTS "reporting"
DROP VIEW IF EXISTS "reporting"."trade_prices_described"
CREATE VIEW "reporting"."trade_prices_described" AS SELECT "t0"."sym" AS "symbol", "t0"."price" AS "execution_price", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" AS "t0"
COMMENT ON COLUMN "reporting"."trade_prices_described"."symbol" IS 'The symbol of the instrument traded'
COMMENT ON COLUMN "reporting"."trade_prices_described"."execution_price" IS 'The price the trade was executed at, before fees'
