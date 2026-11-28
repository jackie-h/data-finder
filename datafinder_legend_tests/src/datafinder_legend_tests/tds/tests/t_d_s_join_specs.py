"""
Ported from legend-engine core_relational ``tds/tests/testTDSJoin.pure``.

Recorded as unsupported: the finder cannot express these yet.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.query_json import finder_named
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported



T_D_S_JOIN_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
    ],
)


T_D_S_JOIN_PERSON_SPECS = FinderSpec(
    finder_name="JoinPersonFinder",
    mapping_file="tds/tests/tds_join_mapping.md",
    expectations=[
        ported("testJoinOnColumnsAfterConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).concatenate(f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]), all=True).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
        ported("testJoinFuncByColAfterQueryWithConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).concatenate(f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]), all=True).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
        ported("testJoinFuncByColToQueryWithConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]).concatenate(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), all=True), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
        ported("testJoinFuncByColAfterQueryWithConcatenateToQueryWithConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).concatenate(f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]), all=True).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]).concatenate(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), all=True), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
        ported("testJoinByColToQueryWithConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]).concatenate(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), all=True), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
        ported("testJoinByColAfterQueryWithConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).concatenate(f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]), all=True).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
        ported("testJoinByColAfterQueryWithConcatenateToQueryWithConcatenate", lambda f: f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]).concatenate(f.find_all([f.first_name().alias("First Name"), f.age().alias("Age_1")]), all=True).join(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]).concatenate(f.find_all([f.first_name().alias("First Name_2"), f.age().alias("Age")]), all=True), lambda l, r: getattr(l, "First Name") == getattr(r, "First Name_2"), how="left")),
    ],
)


def _person_left_join_firm(f):
    firms = finder_named(f, "JoinFirmFinder")
    return f.find_all([f.person_id().alias("personID"), f.last_name().alias("personName"), f.employer_id().alias("eID")]).join(
        firms.find_all([firms.legal_name().alias("firmName"), firms.firm_id().alias("fID")], firms.legal_name().length() > 20),
        lambda a, b: a.eID + 2 == b.fID, how="left")


T_D_S_JOIN_FILTER_SPECS = FinderSpec(
    finder_name="JoinPersonFinder",
    mapping_file="tds/tests/tds_join_filter_mapping.md",
    expectations=[
        ported("testLeftOuterJoinWithFilterOnClassAndFunction", _person_left_join_firm),
    ],
)
