SELECT (EXTRACT(YEAR FROM CAST('2026-03-01' AS DATE)) - EXTRACT(YEAR FROM CAST("t0"."start_date" AS DATE))) AS "Diff Years Start Date" FROM "hr"."employees" AS "t0" WHERE "t0"."id" = 3
