SELECT "t0"."id" AS "Id", CUME_DIST() OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Cume Dist" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
