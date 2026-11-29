SELECT UPPER(TRIM(' Hello ')) AS "two", LENGTH(UPPER('Hello')) AS "then_length", LEFT(REVERSE('Hello'), 2) AS "three" FROM "main"."companies" AS "t0" WHERE "t0"."id" = 1
