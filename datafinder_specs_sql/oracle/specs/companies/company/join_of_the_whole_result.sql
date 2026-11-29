SELECT LISTAGG("t0"."category", '/') WITHIN GROUP (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Join Category" FROM "main"."companies" "t0"
