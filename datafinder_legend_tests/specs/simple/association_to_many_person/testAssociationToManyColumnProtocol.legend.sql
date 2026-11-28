select "root".FIRSTNAME as "firstName", "locationtable_0".PLACE as "place" from personTable as "root" left outer join locationTable as "locationtable_0" on ("root".ID = "locationtable_0".PERSONID)
