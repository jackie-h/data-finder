SELECT arrayStringConcat(arrayMap(t -> t.1, arraySort(t -> t.2, groupArray((t0.category, t0.id)))), '/') AS "Join Category" FROM main.companies AS t0
