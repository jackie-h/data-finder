SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE EXTRACT(YEAR FROM TRUNC(TO_DATE('2024-01-31', 'YYYY-MM-DD'))) = 2024 AND "t0"."id" = 1
