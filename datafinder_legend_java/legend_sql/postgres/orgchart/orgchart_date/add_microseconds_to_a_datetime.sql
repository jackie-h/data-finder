select (Timestamp'2014-12-04 15:22:23' + (INTERVAL '1 MICROSECONDS' * 123456)) as "Add Microseconds 2014-12-04 15:22:23" from hr.employees as "root" where "root".id = 1
