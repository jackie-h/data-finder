SELECT "t0"."id" AS "Id", RPAD("t0"."category", LENGTH("t0"."category") * 3, "t0"."category") AS "Repeat Category" FROM "main"."companies" "t0" ORDER BY "t0"."id" ASC NULLS FIRST
