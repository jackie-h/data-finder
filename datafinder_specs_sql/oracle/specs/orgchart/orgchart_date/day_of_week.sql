SELECT ((TRUNC("t0"."start_date") - TRUNC(TRUNC("t0"."start_date"), 'IW')) + 1) AS "Day Of Week Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 2
