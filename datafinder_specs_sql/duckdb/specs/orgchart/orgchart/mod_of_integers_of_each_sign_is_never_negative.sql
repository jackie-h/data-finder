SELECT (7 % 3 + 3) % 3 AS "both_positive", (-7 % 3 + 3) % 3 AS "negative_dividend", (7 % 3 + 3) % 3 AS "negative_divisor", (-7 % 3 + 3) % 3 AS "both_negative" FROM hr.employees AS t0 WHERE t0.id = 1
