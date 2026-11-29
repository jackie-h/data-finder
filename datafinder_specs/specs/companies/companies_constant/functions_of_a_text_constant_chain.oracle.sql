SELECT UPPER(TRIM(' Hello ')) AS "two", LENGTH(UPPER('Hello')) AS "then_length", SUBSTR(REVERSE('Hello'), 1, 2) AS "three" FROM "main"."companies" "t0" WHERE "t0"."id" = 1
