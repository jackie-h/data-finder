select "root".id as "Id" from main.companies as "root" where ("root".category in (Text'Technology', Text'Finance') and ("root".id is distinct from 1)) order by "Id"
