select (Date'2021-04-30' + (INTERVAL '1 MONTHS' * 1)) as "Add Months Literal(kind='date', value='2021-04-30')" from hr.employees as "root" where "root".id = 1
