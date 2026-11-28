"""
Ported from legend-engine core_relational ``tds/tests/testTDSConcatenate.pure``.

Concatenating (UNION ALL) two projections.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


CONCATENATE_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSimpleConcatenate", lambda f: f.find_all([f.last_name().alias("lastName")]).concatenate(f.find_all([f.last_name().alias("lastName")]), all=True)),
        ported("testMultiConcatenate", lambda f: f.find_all([(f.last_name() + '_0').alias("lastName")]).concatenate(f.find_all([(f.last_name() + '_1').alias("lastName")]), all=True).concatenate(f.find_all([(f.last_name() + '_2').alias("lastName")]), all=True).concatenate(f.find_all([(f.last_name() + '_3').alias("lastName")]), all=True)),
        ported("testConcatenateWithPreOperation1", lambda f: f.find_all([f.last_name().alias("lastName")], f.last_name() != 'hello').concatenate(f.find_all([f.last_name().alias("lastName")]), all=True)),
        ported("testConcatenateWithPostOperation1", lambda f: f.find_all([f.last_name().alias("lastName")]).concatenate(f.find_all([f.last_name().alias("lastName")]), all=True).filter(lambda r: r.lastName != "hello")),
        ported("testConcatenateWithJoin", lambda f: f.find_all([f.last_name().alias("lhs_lastName")]).concatenate(f.find_all([f.last_name().alias("lhs_lastName")]), all=True).join(f.find_all([f.last_name().alias("rhs_lastName"), f.first_name().alias("rhs_firstName")]), lambda l, r: l.lhs_lastName == r.rhs_lastName, how="inner").select("lhs_lastName", "rhs_firstName")),
        ported("testConcatenateWithPreOperation2", lambda f: f.find_all([f.last_name().alias("lastName")]).concatenate(f.find_all([f.last_name().alias("lastName")], f.last_name() != 'hello'), all=True)),
        ported("testConcatenateWithPreOperation3", lambda f: f.find_all([f.last_name().alias("lastName")], f.last_name().eq('hello')).concatenate(f.find_all([f.last_name().alias("lastName")]), all=True)),
        ported("testConcatenateWithPreOperation4", lambda f: f.find_all([f.last_name().alias("lastName")]).concatenate(f.find_all([f.last_name().alias("lastName")], f.last_name().eq('hello')), all=True)),
        ported("testConcatenateWithPostOperation2", lambda f: f.find_all([f.last_name().alias("lastName")]).concatenate(f.find_all([f.last_name().alias("lastName")]), all=True).filter(lambda r: r.lastName == "hello")),
    ],
)
