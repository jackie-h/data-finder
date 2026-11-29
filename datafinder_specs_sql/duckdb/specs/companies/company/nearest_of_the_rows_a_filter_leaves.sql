SELECT t0.name AS "Name" FROM main.companies AS t0 WHERE t0.category = 'Technology' ORDER BY CAST(ARRAY_COSINE_DISTANCE(t0.embedding, CAST([1.0, 0.2, 0.0] AS FLOAT[3])) AS DOUBLE) ASC LIMIT 1
