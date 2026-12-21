select upper(trim(' Hello ')) as "two", length(upper('Hello')) as "then_length", substring(reverse('Hello'), 0, 2) as "three" from main.companies as "root" where "root".id = 1
