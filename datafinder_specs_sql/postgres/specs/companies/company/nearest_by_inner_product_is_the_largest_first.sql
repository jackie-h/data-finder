SELECT "t0"."name" AS "Name" FROM "main"."companies" AS "t0" ORDER BY INNER_PRODUCT("t0"."embedding", CAST(ARRAY[1.0, 0.2, 0.0] AS VECTOR(3))) DESC NULLS LAST LIMIT 2
