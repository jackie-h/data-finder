select count("root".name) as "Count Name" from main.companies as "root" where ("root".category is distinct from Text'Technology')
