SELECT UPPER(TRIM(' Hello ')) AS "two", CHAR_LENGTH(UPPER('Hello')) AS "then_length", leftUTF8(reverseUTF8('Hello'), 2) AS "three" FROM main.companies AS t0 WHERE t0.id = 1
