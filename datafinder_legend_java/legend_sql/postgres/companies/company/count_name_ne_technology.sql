select count("root".name) as "Name Count" from main.companies as "root" where ("root".category is distinct from Text'Technology')
