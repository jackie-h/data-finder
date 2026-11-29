SELECT "t0"."first_name" AS "First Name" FROM "hr"."employees" AS "t0" LEFT OUTER JOIN "hr"."projects" AS "t1" ON ("t0"."emp_id" = "t1"."assignee_id") WHERE "t1"."name" = 'Delta Ops'
