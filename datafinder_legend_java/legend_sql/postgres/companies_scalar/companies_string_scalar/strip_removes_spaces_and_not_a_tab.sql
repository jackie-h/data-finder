select "root".id as "Id", trim(Text'  	 x 	  ') as "strip", ltrim(Text'  	 x 	  ') as "lstrip", rtrim(Text'  	 x 	  ') as "rstrip" from main.companies as "root" where "root".id = 1
