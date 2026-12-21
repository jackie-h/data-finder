select "root".id as "Id", reverse("root".name) as "Reverse Name" from main.companies as "root" where "root".id in (6, 7) order by "Id"
