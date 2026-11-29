SELECT "t0"."code" AS "Code", "t0"."amount" AS "Amount" FROM "mkt"."rates" "t0" WHERE "t0"."code" = 'AAA' AND "t0"."from_z" <= '2021-01-01' AND ("t0"."thru_z" > '2021-01-01' OR "t0"."thru_z" IS NULL)
