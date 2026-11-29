SELECT "t0"."gsn" AS "Gsn" FROM (SELECT "t1"."gsn" AS "gsn", SUM("t1"."qty") AS "quantity" FROM "org"."trades" AS "t1" GROUP BY "t1"."gsn") AS "t0" WHERE "t0"."quantity" > 5
