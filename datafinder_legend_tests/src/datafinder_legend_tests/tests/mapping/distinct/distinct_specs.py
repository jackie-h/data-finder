"""
Ported from legend-engine core_relational ``tests/mapping/distinct/testDistinct.pure``.

A class mapped with ``~distinct`` is a ``Query`` section here (``SELECT DISTINCT``). Legend writes the distinct into the root table when
the whole class is fetched, and into a sub select when properties are projected; the finder always writes the sub select, so the ones
that fetch the whole class are recorded as unsupported. The rest run on mappings in this folder, where each distinct class is a query.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tests/mapping/distinct/testDistinct.pure"


DISTINCT_SPECS = FinderSpec(
    finder_name="IncomeFunctionFinder",
    mapping_file="tests/mapping/distinct/distinct_mapping.md",
    expectations=[
        unsupported("testDistinctMappingWithCaseStatement", f"{_SRC}::testDistinctMappingWithCaseStatement",
                    'select "root"."name" as "name", case when "if_other_info_0".IF_OTHER_NAME is null then \'Unknown\' else "if_other_info_0".IF_OTHER_NAME end as "IfName" from (select distinct "account_info_1".IF_CODE as IF_CODE, case when "account_info_1".IF_NAME is null then \'C\' else "account_info_1".IF_NAME end as "name" from ACCOUNT_INFO as "account_info_1") as "root" left outer join IF_OTHER_INFO as "if_other_info_0" on ("root".IF_CODE = "if_other_info_0".IF_CODE) order by "name" asc, "IfName" asc',
                    'a property mapped to an expression'),
        unsupported("testDistinctMappingSelectAll", f"{_SRC}::testDistinctMappingSelectAll",
                    'select distinct "root".IF_CODE as "code", "root".IF_NAME as "name" from ACCOUNT_INFO as "root"',
                    'the whole class fetched through a distinct mapping, which Legend writes without a sub select'),
        unsupported("testDistinctMappingSelectAllWithFilter", f"{_SRC}::testDistinctMappingSelectAllWithFilter",
                    'select distinct "root".IF_CODE as "code", "root".IF_NAME as "name" from ACCOUNT_INFO as "root" where "root".IF_CODE = 1002',
                    'the whole class fetched through a distinct mapping, which Legend writes without a sub select'),
        ported("testDistinctMappingSimpleProjectSelectAll", lambda f: f.find_all([f.name(), f.code()]).order_by(f.code().ascending())),
        ported("testDistinctMappingSimpleProjectSelectOneOfTheDistinctProperties", lambda f: f.find_all([f.name()]).order_by(f.name().ascending())),
        ported("testDistinctMappingSimpleProjectDistinct", lambda f: f.find_all([f.name()]).distinct()),
    ],
)

DISTINCT_FILTER_SPECS = FinderSpec(
    finder_name="IncomeFunctionFinder",
    mapping_file="tests/mapping/distinct/distinct_filter_mapping.md",
    expectations=[
        unsupported("testDistinctMappingWithFilterSelectAll", f"{_SRC}::testDistinctMappingWithFilterSelectAll",
                    'select distinct "root".IF_CODE as "code", "root".IF_NAME as "name" from ACCOUNT_INFO as "root" where "root".IF_TYPE = \'Type 1\'',
                    'the whole class fetched through a distinct mapping, which Legend writes without a sub select'),
        ported("testDistinctMappingWithFilterSelectOneProperty", lambda f: f.find_all([f.name()]).order_by(f.name().ascending())),
    ],
)

DISTINCT_JOIN_SPECS = FinderSpec(
    finder_name="ClassificationFinder",
    mapping_file="tests/mapping/distinct/distinct_join_mapping.md",
    expectations=[
        ported("testProjectDistinctMappingWithDistinctInJoin", lambda f: f.find_all([f.name(), f.income_functions().name().alias("incomeFunction")])),
        ported("testDistinctMappingWithDistinctInJoinWithFilter", lambda f: f.find_all([f.name(), f.income_functions().name().alias("incomeFunction")], f.name().eq("IfName2"))),
        ported("testDistinctMappingWithDistinctInJoinWithFilterOnJoin", lambda f: f.find_all([f.name(), f.income_functions().name().alias("incomeFunction")], f.income_functions().name().eq("IF 2"))),
    ],
)

DISTINCT_JOIN_INCOME_FUNCTION_SPECS = FinderSpec(
    finder_name="IncomeFunctionFinder",
    mapping_file="tests/mapping/distinct/distinct_join_mapping.md",
    expectations=[
        ported("testDistinctMappingWithJoinProject", lambda f: f.find_all([f.if_name()])),
    ],
)

DISTINCT_DENORM_SPECS = FinderSpec(
    finder_name="FirmAccountFinder",
    mapping_file="tests/mapping/distinct/distinct_denorm_mapping.md",
    expectations=[
        ported("testDistinctMappingWithFullDenormSelfJoins", lambda f: f.find_all([f.name().alias("accountName"), f.income_function().name().alias("IncomeFunction"), f.income_function().desk_head().name().alias("DeskHead")])),
        unsupported("testDistinctMappingWithFullDenormSelfJoinsWithFilterOnJoin", f"{_SRC}::testDistinctMappingWithFullDenormSelfJoinsWithFilterOnJoin",
                    'select "root".id as "pk_0", "root".ACC_NUM as "number", "root".ACCT_NAME as "name" from ACCOUNT_INFO as "root" left outer join (select distinct "root".IF_CODE, "root".IF_NAME, "root".DESKHEAD_ID from ACCOUNT_INFO as "root" where "root".IF_TYPE = \'Type 1\') as "account_info_1" on ("root".IF_CODE = "account_info_1".IF_CODE) where "account_info_1".IF_NAME = \'IF 2\'',
                    'the whole class fetched'),
        unsupported("testDistinctMappingWithFullDenormSelfJoinsWithTwoFiltersOnJoin", f"{_SRC}::testDistinctMappingWithFullDenormSelfJoinsWithTwoFiltersOnJoin",
                    'select "root".id as "pk_0", "root".ACC_NUM as "number", "root".ACCT_NAME as "name" from ACCOUNT_INFO as "root" left outer join (select distinct "root".IF_CODE, "root".IF_NAME, "root".DESKHEAD_ID from ACCOUNT_INFO as "root" where "root".IF_TYPE = \'Type 1\') as "account_info_1" on ("root".IF_CODE = "account_info_1".IF_CODE) where "account_info_1".IF_NAME = \'IF 2\' and "account_info_1".IF_CODE = 1002',
                    'the whole class fetched'),
    ],
)

DISTINCT_DUP_SPECS = FinderSpec(
    finder_name="ClassificationFinder",
    mapping_file="tests/mapping/distinct/distinct_dup_mapping.md",
    expectations=[
        ported("testProjectDistinctMappingWithDistinctInJoinWithDup", lambda f: f.find_all([f.name(), f.income_functions().name().alias("incomeFunction")])),
    ],
)
