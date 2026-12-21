select date_add(TIMESTAMP '2014-12-04 15:22:23',to_microseconds(123456)) as "Add Microseconds Literal(kind='datetime', value='2014-12-04T15:22:23')" from hr.employees as "root" where "root".id = 1
