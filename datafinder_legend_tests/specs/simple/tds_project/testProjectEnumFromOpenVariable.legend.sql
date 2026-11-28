select "root".FIRSTNAME as "firstName", dateadd(day, 1, now()) > now() as "tomorrowGreaterThanToday" from personTable as "root"
