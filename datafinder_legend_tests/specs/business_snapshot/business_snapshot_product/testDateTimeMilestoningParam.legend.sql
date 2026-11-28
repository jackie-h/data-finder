select "root".id as "id" from ProductTableWithBusinessSnapshotMilestoning as "root" where "root".name = 'ProductName1' and "root".snapshotDate = cast(truncate(TIMESTAMP'2015-08-26 02:00:00') as date)
