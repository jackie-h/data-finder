SELECT (CAST(t0.start_date AS DATE) - CAST(((EXTRACT(DOW_ISO FROM CAST(t0.start_date AS DATE)) - 1 + 7) % 7) AS INT)) AS `Most Recent Day Of Week Start Date` FROM hr.employees AS t0 WHERE t0.id = 2
