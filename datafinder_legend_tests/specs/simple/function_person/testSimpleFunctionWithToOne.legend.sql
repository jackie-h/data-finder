select "root".LASTNAME as "lastName", "addresstable_0".NAME as "addressName" from personTable as "root" left outer join addressTable as "addresstable_0" on ("addresstable_0".ID = "root".ADDRESSID)
