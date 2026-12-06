SELECT COUNT("t1"."id") AS "with_a_manager" FROM "hr"."employees" "t0" LEFT OUTER JOIN "hr"."employees" "t1" ON ("t1"."id" = "t0"."manager_id")
