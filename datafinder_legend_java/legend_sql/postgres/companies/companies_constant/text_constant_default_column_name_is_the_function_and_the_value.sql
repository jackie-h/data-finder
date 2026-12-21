select char_length(Text'Hello') as "Length Hello", upper(Text'Hello') as "Upper Hello" from main.companies as "root" where "root".id = 1
