SELECT "t0"."name" AS "Name" FROM "main"."companies" AS "t0" WHERE (NOT "t0"."name" IN ('Acme Corp', 'Acme Industries', 'Gamma LLC') OR "t0"."name" IS NULL) ORDER BY "t0"."name" ASC NULLS FIRST
