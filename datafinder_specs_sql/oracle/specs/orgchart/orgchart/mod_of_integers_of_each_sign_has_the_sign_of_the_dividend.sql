SELECT MOD(7, 3) AS "both_positive", MOD(-7, 3) AS "negative_dividend", MOD(7, -3) AS "negative_divisor", MOD(-7, -3) AS "both_negative" FROM "hr"."employees" "t0" WHERE "t0"."id" = 1
