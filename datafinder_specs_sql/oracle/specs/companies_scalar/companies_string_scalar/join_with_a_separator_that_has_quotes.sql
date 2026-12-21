SELECT LISTAGG("t0"."name", ''', ''') WITHIN GROUP (ORDER BY "t0"."id" ASC NULLS FIRST) AS "names" FROM "main"."companies" "t0" WHERE "t0"."id" IN (4, 8)
