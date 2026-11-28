-- Test data from legend-engine core_relational functions/tests/projection/testExists.pure (the table mainDenorm)
Drop table if exists mainDenorm;
Create Table mainDenorm(id INT, name VARCHAR(200), depName VARCHAR(200));
insert into mainDenorm (id, name, depName) values (1, 'name1', 'name2');
insert into mainDenorm (id, name, depName) values (2, 'name2', 'name1');
insert into mainDenorm (id, name, depName) values (3, 'name3', 'name2');
