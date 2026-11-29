SELECT "t0"."person_id" AS "Id" FROM (SELECT "t1"."person_id" AS "person_id", 'Mr ' || "t1"."first_name" AS "text" FROM "org"."people" "t1") "t0" WHERE "t0"."text" = 'Mr Ann'
