SELECT "t0"."name" AS "Name", "t1"."name" AS "Manager Name" FROM "hr"."employees" "t0" LEFT OUTER JOIN "hr"."employees" "t1" ON ("t1"."id" = "t0"."manager_id") WHERE "t0"."name" = 'Dave'
