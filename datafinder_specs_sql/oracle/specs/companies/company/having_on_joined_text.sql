SELECT "t0"."category" AS "Category", LISTAGG("t0"."name", ',') AS "Join Name" FROM "main"."companies" "t0" GROUP BY "t0"."category" HAVING LISTAGG("t0"."name", ',') LIKE '%Gamma%'
