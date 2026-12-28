SELECT MIN('O''Brien') AS "string_min", MAX('O''Brien') AS "string_max", MIN(UPPER('abc')) AS "function_min", MAX(UPPER('abc')) AS "function_max" FROM "main"."companies" AS "t0" WHERE "t0"."id" = 1
