select "root".id as "Id", trim('  	 x 	  ') as "strip", ltrim('  	 x 	  ') as "lstrip", rtrim('  	 x 	  ') as "rstrip" from main.companies as "root" where "root".id = 1
