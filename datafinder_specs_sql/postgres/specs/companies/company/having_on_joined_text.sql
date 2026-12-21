SELECT "t0"."category" AS "Category", STRING_AGG("t0"."name", ',') AS "Join Name" FROM "main"."companies" AS "t0" GROUP BY "t0"."category" HAVING STRING_AGG("t0"."name", ',') LIKE '%Gamma%'
