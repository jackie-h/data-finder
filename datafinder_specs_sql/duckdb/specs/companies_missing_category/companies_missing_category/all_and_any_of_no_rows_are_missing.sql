SELECT BOOL_AND(CAST(t0.id > 0 AS BOOLEAN)) AS "all_ids", BOOL_OR(CAST(t0.id > 0 AS BOOLEAN)) AS "any_ids" FROM main.companies AS t0 WHERE t0.id = 99
