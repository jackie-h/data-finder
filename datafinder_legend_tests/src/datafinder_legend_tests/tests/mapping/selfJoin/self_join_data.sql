-- Test data from legend-engine core_relational tests/mapping/selfJoin/selfJoin.pure::createTablesAndFillDb
Drop table if exists orgTable;
Create Table orgTable(id INT, parentId INT, name VARCHAR(200));
insert into orgTable (id, parentId, name) values (1, -1, 'ROOT');
insert into orgTable (id, parentId, name) values (2, 1, 'Firm X');
insert into orgTable (id, parentId, name) values (3, 1, 'Firm A');
insert into orgTable (id, parentId, name) values (4, 2, 'Securities');
insert into orgTable (id, parentId, name) values (5, 2, 'Banking');
insert into orgTable (id, parentId, name) values (6, 2, 'Federation');
insert into orgTable (id, parentId, name) values (7, 5, 'Banking_c1');
insert into orgTable (id, parentId, name) values (8, 5, 'Banking_c2');
insert into orgTable (id, parentId, name) values (9, 7, 'Banking_c1_c1');
