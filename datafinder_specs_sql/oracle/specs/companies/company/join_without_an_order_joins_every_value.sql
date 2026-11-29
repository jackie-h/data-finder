SELECT "t0"."category" AS "Category", LISTAGG("t0"."name", ',') AS "Join Name" FROM "main"."companies" "t0" WHERE "t0"."category" = 'Manufacturing' GROUP BY "t0"."category"
