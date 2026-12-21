select "root".id as "Id" from main.companies as "root" where ("root".category not in ('Finance', 'Technology') OR "root".category is null) order by "Id"
