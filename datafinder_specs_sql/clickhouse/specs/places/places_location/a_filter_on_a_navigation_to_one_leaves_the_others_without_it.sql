SELECT t0.id AS "Id", t1.name AS "Person Name" FROM geo.locations AS t0 LEFT OUTER JOIN geo.people AS t1 ON (t1.id = t0.person_id AND t1.name = 'Ann') ORDER BY t0.id ASC NULLS FIRST
