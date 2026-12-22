select (Date'2019-02-28' + (INTERVAL '1 YEARS' * 1)) as "Add Years 2019-02-28" from hr.employees as "root" where "root".id = 1
