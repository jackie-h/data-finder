SELECT "t0"."symbol" AS "Symbol" FROM "mkt"."quotes" AS "t0" WHERE "t0"."taken_at" >= '2024-01-01 00:00:00' AND "t0"."taken_at" <= '2024-01-01 23:59:59' ORDER BY "t0"."symbol" ASC NULLS FIRST
