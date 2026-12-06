SELECT COUNT("t1"."id") AS "reports" FROM "hr"."employees" AS "t0" LEFT OUTER JOIN "hr"."employees" AS "t1" ON ("t0"."id" = "t1"."manager_id")
