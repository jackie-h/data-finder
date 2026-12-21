select ceiling(1.2) as "ceil", cast(floor(1.8) as INTEGER) as "floor", sqrt(2.25) as "sqrt", abs(-1.5) as "abs" from main.companies as "root" where "root".id = 1
