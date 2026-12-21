select date_add(TIMESTAMP '2014-12-04 15:22:23',to_microseconds(1500000)) as "Expression" from hr.employees as "root" where "root".id = 1
