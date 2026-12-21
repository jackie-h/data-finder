SELECT "t0"."name" AS "Name" FROM "main"."companies" AS "t0" WHERE "t0"."category" = 'Technology' ORDER BY COSINE_DISTANCE("t0"."embedding", CAST(ARRAY[1.0, 0.2, 0.0] AS VECTOR(3))) ASC LIMIT 1
