select date_add(DATE '2020-03-31',to_months(-1)) as "Subtract Months 2020-03-31" from hr.employees as "root" where "root".id = 1
