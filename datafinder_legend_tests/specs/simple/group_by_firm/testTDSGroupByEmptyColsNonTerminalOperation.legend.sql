select "subselect"."Firm Count" as "Firm Count" from (select count(*) as "Firm Count" from firmTable as "root") as "subselect" where "subselect"."Firm Count" > 10
