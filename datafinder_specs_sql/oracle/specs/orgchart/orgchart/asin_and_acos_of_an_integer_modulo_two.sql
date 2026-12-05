SELECT "t0"."id" AS "Id", MOD("t0"."id", 2) AS "odd", ASIN(MOD("t0"."id", 2)) AS "asin", ACOS(MOD("t0"."id", 2)) AS "acos" FROM "hr"."employees" "t0" ORDER BY "t0"."id" ASC NULLS FIRST
