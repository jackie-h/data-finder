SELECT "t0"."name" AS "Name" FROM "hr"."employees" "t0" LEFT OUTER JOIN "hr"."employees" "t1" ON ("t1"."id" = "t0"."manager_id") WHERE UPPER("t1"."name") = 'ALICE' ORDER BY "t0"."id" ASC NULLS FIRST
