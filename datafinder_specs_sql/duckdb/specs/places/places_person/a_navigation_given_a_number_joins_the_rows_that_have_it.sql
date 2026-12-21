SELECT t0.name AS "Name", t1.place AS "Locations Place" FROM geo.people AS t0 LEFT OUTER JOIN geo.locations AS t1 ON (t0.id = t1.person_id AND t1.visits = 5) ORDER BY t0.name ASC NULLS FIRST
