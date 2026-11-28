"""
Ported from legend-engine core_relational ``tests/mapping/union/testUnionWithMultipleChainedJoins.pure``.

X, Y and Z are each the union of 2, 3 or 4 milestoned tables, and the five variants say which set of one joins which set of the next. Each table of a
union is a set with an id of its own, and the associations name the pairs of sets that join (see the mappings). The
finder's rows are Legend's on Legend's data; its SQL has neither the null padding of the union nor the link tables.
Two of the tests (a view of a view of a union) are recorded as unsupported.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import ported, unsupported

_SRC = "tests/mapping/union/testUnionWithMultipleChainedJoins.pure"

_QUERY = lambda f: f.find_all("2018-01-01", None, [f.pk().alias("x_pk"), f.y().pk().alias("y_pk"), f.y().z().pk().alias("z_pk")])  # noqa: E731


UNION_CHAINED_2_SETS_V1_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_2sets_v1_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross2SetsV1", _QUERY),
    ],
)

UNION_CHAINED_2_SETS_V2_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_2sets_v2_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross2SetsV2", _QUERY),
    ],
)

UNION_CHAINED_2_SETS_V3_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_2sets_v3_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross2SetsV3", _QUERY),
    ],
)

UNION_CHAINED_2_SETS_V4_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_2sets_v4_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross2SetsV4", _QUERY),
    ],
)

UNION_CHAINED_2_SETS_V5_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_2sets_v5_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross2SetsV5", _QUERY),
    ],
)

UNION_CHAINED_3_SETS_V1_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_3sets_v1_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross3SetsV1", _QUERY),
    ],
)

UNION_CHAINED_3_SETS_V2_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_3sets_v2_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross3SetsV2", _QUERY),
    ],
)

UNION_CHAINED_3_SETS_V3_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_3sets_v3_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross3SetsV3", _QUERY),
    ],
)

UNION_CHAINED_3_SETS_V4_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_3sets_v4_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross3SetsV4", _QUERY),
    ],
)

UNION_CHAINED_3_SETS_V5_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_3sets_v5_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross3SetsV5", _QUERY),
    ],
)

UNION_CHAINED_4_SETS_V1_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_4sets_v1_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross4SetsV1", _QUERY),
    ],
)

UNION_CHAINED_4_SETS_V2_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_4sets_v2_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross4SetsV2", _QUERY),
    ],
)

UNION_CHAINED_4_SETS_V3_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_4sets_v3_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross4SetsV3", _QUERY),
    ],
)

UNION_CHAINED_4_SETS_V4_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_4sets_v4_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross4SetsV4", _QUERY),
    ],
)

UNION_CHAINED_4_SETS_V5_SPECS = FinderSpec(
    finder_name="XFinder",
    mapping_file="tests/mapping/union/union_chained_4sets_v5_mapping.md",
    expectations=[
        ported("testUnionWithChainedJoinsAcross4SetsV5", _QUERY),
    ],
)


UNION_CHAINED_VIEWS_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testViewToViewToUnion", f"{_SRC}::testViewToViewToUnion",
                    'select "unionalias_0"."Z1pk_Z2pk" as "z" from (select "root".pk as pk, "root".fk as fk, \'2018-01-01\' as "k_businessDate" from X0 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "root" left outer join (select "root".pk as pk, "root".fk as fk, \'2018-01-01\' as "k_businessDate" from X0 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "vx2_0" on ("root".fk = "vx2_0".pk) left outer join (select "unionalias_1".pk as pk, "unionalias_1"."Z1pk_Z2pk" as "Z1pk_Z2pk" from (select "root".from_z as "from_z_0", "root".thru_z as "thru_z_0", null as "from_z_1", null as "thru_z_1", "root".pk as pk, "root".pk as "Z1pk_Z2pk" from Z1 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\' union all select null as "from_z_0", null as "thru_z_0", "root".from_z as "from_z_1", "root".thru_z as "thru_z_1", "root".pk as pk, "root".pk as "Z1pk_Z2pk" from Z2 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "unionalias_1" where (coalesce("unionalias_1"."from_z_0", "unionalias_1"."from_z_1") <= DATE\'2018-01-01\' and coalesce("unionalias_1"."thru_z_0", "unionalias_1"."thru_z_1") > DATE\'2018-01-01\') or coalesce("unionalias_1"."from_z_0", "unionalias_1"."from_z_1", "unionalias_1"."thru_z_0", "unionalias_1"."thru_z_1") is null) as "unionalias_0" on ("vx2_0".fk = "unionalias_0".pk)',
                    'an association between sets whose path joins through a second table (here the view VX2 of X0): the loader joins a pair of sets on one row, and a path of several rows only where the sets are not named'),
        unsupported("testUnionedViewsToViewToUnion", f"{_SRC}::testUnionedViewsToViewToUnion",
                    'select "unionalias_1"."Z1pk_Z2pk" as "z" from (select "root".pk as "pk_0_0", null as "pk_0_1", "root".fk as fk_0, null as fk_1 from (select "root".pk as pk, "root".fk as fk, \'2018-01-01\' as "k_businessDate" from X0 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "root" union all select null as "pk_0_0", "root".pk as "pk_0_1", null as fk_0, "root".fk as fk_1 from (select "root".pk as pk, "root".fk as fk, \'2018-01-01\' as "k_businessDate" from X0 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "root") as "unionBase" left outer join (select "root".pk as pk, "root".fk as fk, \'2018-01-01\' as "k_businessDate" from X0 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "vx2_0" on ("unionBase".fk_0 = "vx2_0".pk or "unionBase".fk_1 = "vx2_0".pk) left outer join (select "unionalias_2".pk as pk, "unionalias_2"."Z1pk_Z2pk" as "Z1pk_Z2pk" from (select "root".from_z as "from_z_0", "root".thru_z as "thru_z_0", null as "from_z_1", null as "thru_z_1", "root".pk as pk, "root".pk as "Z1pk_Z2pk" from Z1 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\' union all select null as "from_z_0", null as "thru_z_0", "root".from_z as "from_z_1", "root".thru_z as "thru_z_1", "root".pk as pk, "root".pk as "Z1pk_Z2pk" from Z2 as "root" where "root".from_z <= DATE\'2018-01-01\' and "root".thru_z > DATE\'2018-01-01\') as "unionalias_2" where (coalesce("unionalias_2"."from_z_0", "unionalias_2"."from_z_1") <= DATE\'2018-01-01\' and coalesce("unionalias_2"."thru_z_0", "unionalias_2"."thru_z_1") > DATE\'2018-01-01\') or coalesce("unionalias_2"."from_z_0", "unionalias_2"."from_z_1", "unionalias_2"."thru_z_0", "unionalias_2"."thru_z_1") is null) as "unionalias_1" on ("vx2_0".fk = "unionalias_1".pk)',
                    'an association between sets whose path joins through a second table (here the view VX2 of X0): the loader joins a pair of sets on one row, and a path of several rows only where the sets are not named'),
    ],
)
