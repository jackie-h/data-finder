SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE LENGTH("t0"."name") > LENGTH("t0"."category") + 1 ORDER BY "t0"."id" ASC NULLS FIRST
