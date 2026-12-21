select count(1) as "n" from (select distinct "people_1".firm_id as firm_id, "people_1".firm_name as firm_name from org.people as "people_1") as "root"
