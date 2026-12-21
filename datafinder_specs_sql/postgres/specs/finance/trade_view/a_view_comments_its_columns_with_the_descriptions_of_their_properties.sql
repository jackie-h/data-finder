CREATE SCHEMA IF NOT EXISTS "reporting"
DROP VIEW IF EXISTS "reporting"."trade_prices_commented"
CREATE VIEW "reporting"."trade_prices_commented" AS SELECT "t0"."sym" AS "symbol", "t0"."price" AS "price", "t0"."price" * 2 AS "double_price", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" AS "t0"
COMMENT ON COLUMN "reporting"."trade_prices_commented"."symbol" IS 'The symbol of the instrument traded'
COMMENT ON COLUMN "reporting"."trade_prices_commented"."price" IS 'The price at which trade was executed'
COMMENT ON COLUMN "reporting"."trade_prices_commented"."double_price" IS 'The price after the 2x markup'
