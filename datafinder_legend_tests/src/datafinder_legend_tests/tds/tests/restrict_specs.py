"""
Ported from legend-engine core_relational ``tds/tests/testTDSRestrict.pure``.

Restricting the columns of a projection or a group by. A restrict after a group by is a derived table in
Legend; here the group by selects only the columns that are kept, which returns the same rows.
Mapping: tests/simple_mapping.md.
"""
import datetime

from datafinder import constant
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tds/tests/testTDSRestrict.pure"

RESTRICT_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testProjectAllColumns_Single", lambda f: f.find_all([f.first_name()])),
        ported("testLowerProjectColsEliminated", lambda f: f.find_all([f.first_name()])),
        ported("testRestrictOnGroupByEleminatesUncessaryAggs", lambda f: f.find_all([f.firm().legal_name(), f.first_name().count()])
                      .group_by(f.firm().legal_name()).order_by(f.firm().legal_name().ascending())),
        ported("testRestrictOnGroupByColumn_SubSetOfGroupByColumns", lambda f: f.find_all([f.firm().legal_name(), f.first_name().count()])
               .group_by(f.firm().legal_name(), f.locations().place())
               .order_by(f.firm().legal_name().ascending(), f.first_name().count().ascending())),
        ported("testRestrictOnGroupByColumn_DropAllAggColumns", lambda f: f.find_all([f.firm().legal_name()])
                      .group_by(f.firm().legal_name(), f.locations().place()).order_by(f.firm().legal_name().ascending())),
        ported("testProjectAllColumns_Mulitple", lambda f: f.find_all([f.first_name(), constant("Hello")])),
        ported("testLowerProjectColsNotEliminatedWithDistinct", lambda f: f.find_all([f.first_name().alias("firstName"), constant("Hello").alias("Hello")]).order_by(f.first_name().ascending()).distinct().select("firstName")),
        ported("testLowerProjectColsNotEliminatedWithSort", lambda f: (lambda r: r.order_by(r["Hello"].ascending(), r["firstName"].ascending()).select("firstName"))(f.find_all([f.first_name().alias("firstName"), constant("Hello").alias("Hello")]))),
        unsupported("testRestrictWithPostProcessor", f"{_SRC}::testRestrictWithPostProcessor",
                    'select "persontable_0"."firstName" as "firstName" from (select "root".FIRSTNAME as "firstName", \'Hello\' as "Hello" from personTable as "root" order by "Hello" asc, "firstName" asc) as "persontable_0"',
                    'a post processor on the runtime (sqlQueryPostProcessors), which with a restrict after a sort wraps the query in a subselect'),
        ported("testRestrictOnGroupByEleminatesUnnecessaryAggsWithDistinct", lambda f: f.find_all([f.firm().legal_name().alias("Firm"), f.first_name().count().alias("People count"), f.age().max().alias("Max Age")]).group_by(f.firm().legal_name()).order_by(f.firm().legal_name().ascending()).distinct().select("Firm", "People count")),
    ],
)
