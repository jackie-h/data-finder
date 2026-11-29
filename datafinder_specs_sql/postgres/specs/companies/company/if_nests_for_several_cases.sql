SELECT CASE WHEN "t0"."id" < 2 THEN 'low' ELSE CASE WHEN "t0"."id" < 4 THEN 'mid' ELSE 'high' END END AS "Expression" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
