SELECT COALESCE("t0"."name", 'nobody') AS "Fill Null Name" FROM "hr"."employees" AS "t0" WHERE "t0"."name" = 'Bob'
