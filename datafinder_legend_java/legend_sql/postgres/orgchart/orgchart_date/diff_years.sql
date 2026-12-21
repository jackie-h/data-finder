select (DATE_PART('year', Date'2026-03-01') - DATE_PART('year', "root".start_date)) as "Diff Years Start Date" from hr.employees as "root" where "root".id = 3
