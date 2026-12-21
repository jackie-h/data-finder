select (Date'2020-03-31' + (INTERVAL '1 MONTHS' * -1)) as "Subtract Months Literal(kind='date', value='2020-03-31')" from hr.employees as "root" where "root".id = 1
