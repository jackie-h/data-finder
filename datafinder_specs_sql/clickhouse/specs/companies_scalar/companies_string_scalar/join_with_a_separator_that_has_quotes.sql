SELECT arrayStringConcat(arrayMap(t -> t.1, arraySort(t -> t.2, groupArray((t0.name, t0.id)))), ''', ''') AS "names" FROM main.companies AS t0 WHERE t0.id IN (4, 8)
