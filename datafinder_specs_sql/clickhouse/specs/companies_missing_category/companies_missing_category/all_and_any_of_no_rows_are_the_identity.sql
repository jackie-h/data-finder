SELECT COALESCE(minOrNull((t0.id > 0) <> 0), TRUE) AS "all_ids", COALESCE(maxOrNull((t0.id > 0) <> 0), FALSE) AS "any_ids" FROM main.companies AS t0 WHERE t0.id = 99
