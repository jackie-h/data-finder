select "root".id as "Id" from main.companies as "root" where ("root".category is distinct from "root".name) order by "Id"
