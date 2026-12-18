CREATE SCHEMA IF NOT EXISTS "reporting"
DROP MATERIALIZED VIEW IF EXISTS "reporting"."trade_prices_stored"
CREATE MATERIALIZED VIEW "reporting"."trade_prices_stored" AS SELECT "t0"."sym" AS "symbol", "t0"."price" AS "price", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" AS "t0" WITH DATA
