"""
Ported from legend-engine core_relational ``tds/tests/testSort.pure``.

Sorting, including several sorts in a row.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported


SORT_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testSimpleSortAscInputToProject", lambda f: f.find_all([f.last_name()]).order_by(f.last_name().ascending())),
        ported("testSimpleSortAsc", lambda f: f.find_all([f.first_name()]).order_by(f.first_name().ascending())),
        ported("testSimpleSortAscWithPreval", lambda f: f.find_all([f.first_name()]).order_by(f.first_name().ascending())),
        ported("testSimpleSortAscHelper", lambda f: f.find_all([f.first_name()]).order_by(f.first_name().ascending())),
        ported("testSimpleSortDesc", lambda f: f.find_all([f.first_name()]).order_by(f.first_name().descending())),
        ported("testSimpleSortDescHelper", lambda f: f.find_all([f.first_name()]).order_by(f.first_name().descending())),
        ported("testDoubleSortAsc1", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.first_name().ascending(), f.address().name().ascending())),
        ported("testDoubleSortAsc1Helper", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.first_name().ascending(), f.address().name().ascending())),
        ported("testDoubleSortAsc1Chain", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.first_name().ascending()).order_by(f.address().name().ascending())),
        ported("testDoubleSortAsc2", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().ascending(), f.first_name().ascending())),
        ported("testDoubleSortAsc2Helper", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().ascending(), f.first_name().ascending())),
        ported("testDoubleSortAsc2Chain", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().ascending()).order_by(f.first_name().ascending())),
        ported("testDoubleSortDesc1Helper", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.first_name().descending(), f.address().name().descending())),
        ported("testDoubleSortDesc1Chain", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.first_name().descending()).order_by(f.address().name().descending())),
        ported("testDoubleSortDesc2Helper", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().descending(), f.first_name().descending())),
        ported("testDoubleSortDesc2Chain", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().descending()).order_by(f.first_name().descending())),
        ported("testDoubleSortMixed", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().descending(), f.first_name().ascending())),
        ported("testDoubleSortMixedChain", lambda f: f.find_all([f.first_name(), f.address().name()]).order_by(f.address().name().descending()).order_by(f.first_name().ascending())),
        ported("testSimpleSortAscEmptyFirst", lambda f: f.find_all([f.last_name().alias("Name"), f.manager().last_name().alias("ManagerName")]).order_by(f.manager().last_name().ascending(nulls="first"))),
        ported("testSimpleSortAscEmptyLast", lambda f: f.find_all([f.last_name().alias("Name"), f.manager().last_name().alias("ManagerName")]).order_by(f.manager().last_name().ascending(nulls="last"))),
        ported("testOlapRankDescEmptyLastH2", lambda f: (lambda r: r.order_by(r["Firm"].ascending(), r["Rank"].ascending(), r["Name"].ascending()).limit(10))(f.find_all([f.firm().legal_name().alias("Firm"), f.last_name().alias("Name"), f.manager().last_name().alias("ManagerName")]).extend(Rank=lambda r: r.ManagerName.rank(partition_by=[r.Firm], order_by=[r.ManagerName.descending(nulls="last")])))),
        ported("testOlapRankDescEmptyFirstH2", lambda f: (lambda r: r.order_by(r["Firm"].ascending(), r["Rank"].ascending(), r["Name"].ascending()).limit(10))(f.find_all([f.firm().legal_name().alias("Firm"), f.last_name().alias("Name"), f.manager().last_name().alias("ManagerName")]).extend(Rank=lambda r: r.ManagerName.rank(partition_by=[r.Firm], order_by=[r.ManagerName.descending(nulls="first")])))),
    ],
)
