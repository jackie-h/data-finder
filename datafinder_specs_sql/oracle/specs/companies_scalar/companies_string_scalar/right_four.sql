SELECT SUBSTR("t0"."name", GREATEST((LENGTH("t0"."name") - 4) + 1, 1)) AS "Right Name" FROM "main"."companies" "t0" WHERE "t0"."id" = 2
