SELECT "t0"."name" AS "Name" FROM "hr"."employees" "t0" LEFT OUTER JOIN "hr"."employees" "t1" ON ("t1"."id" = "t0"."manager_id") ORDER BY "t1"."name" ASC NULLS FIRST, "t0"."name" DESC NULLS LAST
