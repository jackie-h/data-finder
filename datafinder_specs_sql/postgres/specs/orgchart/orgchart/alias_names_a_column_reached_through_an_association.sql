SELECT "t0"."name" AS "Employee", "t1"."name" AS "Boss" FROM "hr"."employees" AS "t0" LEFT OUTER JOIN "hr"."employees" AS "t1" ON ("t1"."id" = "t0"."manager_id") WHERE "t0"."name" = 'Bob'
