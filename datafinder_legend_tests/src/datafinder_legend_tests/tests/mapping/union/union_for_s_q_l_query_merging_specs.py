"""
Ported from legend-engine core_relational ``tests/mapping/union/testUnionForSQLQueryMerging.pure``.

A, B, C and D are each the union of two sets, joined set to set: the sets of one number join each other.
Mapping: tests/mapping/union/union_merging_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tests/mapping/union/testUnionForSQLQueryMerging.pure"


UNION_FOR_S_Q_L_QUERY_MERGING_SPECS = FinderSpec(
    finder_name="AFinder",
    mapping_file="tests/mapping/union/union_merging_mapping.md",
    expectations=[
        ported("testSQLQueryMergingForFilters", lambda f: f.find_all([f.pk().alias("a_pk")], f.b().pk().eq(11).and_(f.b().c().pk().eq(111)))),
        ported("testSQLQueryMergingForFiltersDeep", lambda f: f.find_all([f.pk().alias("a_pk")], f.b().pk().eq(11).and_(f.b().c().pk().eq(111)).and_(f.b().c().d().pk().eq(1111)))),
        ported("testSQLQueryMergingForProjections", lambda f: f.find_all([f.pk().alias("a_pk"), f.b().pk().alias("b_pk"), f.b().c().pk().alias("c_pk")])),
        ported("testSQLQueryMergingForProjectionsDeep", lambda f: f.find_all([f.pk().alias("a_pk"), f.b().pk().alias("b_pk"), f.b().c().pk().alias("c_pk"), f.b().c().d().pk().alias("d_pk")])),
        ported("testSQLQueryMergingForFiltersAndProjections", lambda f: f.find_all([f.pk().alias("a_pk"), f.b().pk().alias("b_pk"), f.b().c().pk().alias("c_pk")], f.pk().eq(1).and_(f.b().pk().eq(11)).and_(f.b().c().pk().eq(111)))),
        ported("testSQLQueryMergingForFiltersAndProjectionsDeep", lambda f: f.find_all([f.pk().alias("a_pk"), f.b().pk().alias("b_pk"), f.b().c().pk().alias("c_pk"), f.b().c().d().pk().alias("d_pk")], f.pk().eq(1).and_(f.b().pk().eq(11)).and_(f.b().c().pk().eq(111)).and_(f.b().c().d().pk().eq(1111)))),
        unsupported("testSQLQueryMergingForInnerJoins", f"{_SRC}::testSQLQueryMergingForInnerJoins",
                    'select "unionBase"."aTable1pk_aTable2pk" as "a_pk", "unionBase"."A1B1cTable1c1_A2B2cTable2c1" as "a_p1", "unionBase"."A1B1cTable1c2_A2B2cTable2c2" as "a_p2" from (select "root".pk as "pk_0_0", null as "pk_0_1", "root".pk as "aTable1pk_aTable2pk", "btable1_0".c1 as "A1B1cTable1c1_A2B2cTable2c1", "btable1_2".c2 as "A1B1cTable1c2_A2B2cTable2c2" from aTable1 as "root" left outer join (select "btable1_1".fk as fk, "ctable1_0".c1 as c1 from bTable1 as "btable1_1" inner join cTable1 as "ctable1_0" on ("btable1_1".fk = "ctable1_0".fk and "ctable1_0".fk = 8)) as "btable1_0" on ("root".fk = "btable1_0".fk) left outer join (select "btable1_1".fk as fk, "ctable1_0".c2 as c2 from bTable1 as "btable1_1" inner join cTable1 as "ctable1_0" on ("btable1_1".fk = "ctable1_0".fk and "ctable1_0".fk = 9)) as "btable1_2" on ("root".fk = "btable1_2".fk) union all select null as "pk_0_0", "root".pk as "pk_0_1", "root".pk as "aTable1pk_aTable2pk", "btable2_0".c1 as "A1B1cTable1c1_A2B2cTable2c1", "btable2_2".c2 as "A1B1cTable1c2_A2B2cTable2c2" from aTable2 as "root" left outer join (select "btable2_1".fk as fk, "ctable2_0".c1 as c1 from bTable2 as "btable2_1" inner join cTable2 as "ctable2_0" on ("btable2_1".fk = "ctable2_0".fk and "ctable2_0".fk = 8)) as "btable2_0" on ("root".fk = "btable2_0".fk) left outer join (select "btable2_1".fk as fk, "ctable2_0".c2 as c2 from bTable2 as "btable2_1" inner join cTable2 as "ctable2_0" on ("btable2_1".fk = "ctable2_0".fk and "ctable2_0".fk = 9)) as "btable2_2" on ("root".fk = "btable2_2".fk)) as "unionBase"',
                    'properties read through a chain of inner joins in a set (p1, p2 and p3 through B, C and D), which a set\'s query would have to read with a join on each'),
        unsupported("testSQLQueryMergingForInnerJoins2", f"{_SRC}::testSQLQueryMergingForInnerJoins2",
                    'select "unionBase"."aTable1pk_aTable2pk" as "a_pk", "unionBase"."A1B1cTable1c1_A2B2cTable2c1" as "a_p1", "unionBase"."A1B1dTable1pk_A2B2dTable2pk" as "a_p3" from (select "root".pk as "pk_0_0", null as "pk_0_1", "root".pk as "aTable1pk_aTable2pk", "btable1_0".c1 as "A1B1cTable1c1_A2B2cTable2c1", "btable1_2".pk as "A1B1dTable1pk_A2B2dTable2pk" from aTable1 as "root" left outer join (select "btable1_1".fk as fk, "ctable1_0".c1 as c1 from bTable1 as "btable1_1" inner join cTable1 as "ctable1_0" on ("btable1_1".fk = "ctable1_0".fk and "ctable1_0".fk = 8)) as "btable1_0" on ("root".fk = "btable1_0".fk) left outer join (select "btable1_1".fk as fk, "dtable1_0".pk as pk from bTable1 as "btable1_1" inner join cTable1 as "ctable1_0" on ("btable1_1".fk = "ctable1_0".fk and "ctable1_0".fk = 9) inner join dTable1 as "dtable1_0" on ("ctable1_0".fk = "dtable1_0".fk)) as "btable1_2" on ("root".fk = "btable1_2".fk) union all select null as "pk_0_0", "root".pk as "pk_0_1", "root".pk as "aTable1pk_aTable2pk", "btable2_0".c1 as "A1B1cTable1c1_A2B2cTable2c1", "btable2_2".pk as "A1B1dTable1pk_A2B2dTable2pk" from aTable2 as "root" left outer join (select "btable2_1".fk as fk, "ctable2_0".c1 as c1 from bTable2 as "btable2_1" inner join cTable2 as "ctable2_0" on ("btable2_1".fk = "ctable2_0".fk and "ctable2_0".fk = 8)) as "btable2_0" on ("root".fk = "btable2_0".fk) left outer join (select "btable2_1".fk as fk, "dtable2_0".pk as pk from bTable2 as "btable2_1" inner join cTable2 as "ctable2_0" on ("btable2_1".fk = "ctable2_0".fk and "ctable2_0".fk = 9) inner join dTable2 as "dtable2_0" on ("ctable2_0".fk = "dtable2_0".fk)) as "btable2_2" on ("root".fk = "btable2_2".fk)) as "unionBase"',
                    'properties read through a chain of inner joins in a set (p1, p2 and p3 through B, C and D), which a set\'s query would have to read with a join on each'),
    ],
)
