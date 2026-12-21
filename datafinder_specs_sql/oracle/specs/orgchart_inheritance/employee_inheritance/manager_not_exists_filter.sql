SELECT "t0"."first_name" AS "First Name" FROM "hr"."employees" "t0" LEFT OUTER JOIN "hr"."employees" "t1" ON ("t1"."emp_id" = "t0"."manager_id") WHERE "t1"."emp_id" IS NULL
