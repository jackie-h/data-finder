"""The data each ported mapping's specs run on: Legend's test data, as a script that creates and fills the tables.

A data set is one script of Legend's data (``tests/simple_data.sql``). Each mapping that has specs runs on one. The specs of every mapping that
shares a data set are the suite of that data set (see suites.py).
"""
from __future__ import annotations

_VARIANTS = {
    "tests/mapping/union/union_chained_2sets_v1_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_2sets_v2_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_2sets_v3_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_2sets_v4_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_2sets_v5_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_3sets_v1_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_3sets_v2_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_3sets_v3_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_3sets_v4_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_3sets_v5_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_4sets_v1_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_4sets_v2_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_4sets_v3_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_4sets_v4_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_chained_4sets_v5_mapping.md": "tests/mapping/union/union_chained_data.sql",
    "tests/mapping/union/union_filter_mapping.md": "tests/mapping/union/union_data.sql",
    "tests/mapping/union/union_to_union_extra_mapping.md": "tests/mapping/union/union_data.sql",
    "tests/mapping/union/union_same_join_mapping.md": "tests/mapping/union/union_data.sql",
    "tests/mapping/groupBy/group_by_filter_mapping.md": "tests/mapping/groupBy/group_by_data.sql",
    "tests/mapping/groupBy/group_by_two_mapping.md": "tests/mapping/groupBy/group_by_data.sql",
    "tests/mapping/filter/org_filter_mapping.md": "tests/mapping/filter/org_data.sql",
    "tests/mapping/filter/org_filter_join_mapping.md": "tests/mapping/filter/org_data.sql",
    "tests/mapping/groupBy/group_by_mapping.md": "tests/mapping/groupBy/group_by_data.sql",
    "milestoning/tests/propagation_mapping.md": "milestoning/tests/propagation_data.sql",
    "tests/mapping/union/union_partial_address_mapping.md": "tests/mapping/union/union_data.sql",
    "tests/mapping/union/union_partial_firm_key_mapping.md": "tests/mapping/union/union_data.sql",
    "milestoning/tests/business_snapshot_union_mapping.md": "milestoning/tests/business_snapshot_data.sql",
    "milestoning/tests/processing_snapshot_union_mapping.md": "milestoning/tests/processing_snapshot_data.sql",
    "tests/mapping/union/union_merging_mapping.md": "tests/mapping/union/union_merging_data.sql",
    "tests/mapping/union/union_application_embedded_mapping.md": "tests/mapping/union/union_application_embedded_data.sql",
    "tests/mapping/union/union_application_mapping.md": "tests/mapping/union/union_application_data.sql",
    "tests/mapping/union/union_mapping.md": "tests/mapping/union/union_data.sql",
    "tests/mapping/union/union_single_property_mapping.md": "tests/mapping/union/union_data.sql",
    "tds/tests/tds_join_filter_mapping.md": "tests/simple_data.sql",
    "tds/tests/tds_join_mapping.md": "tests/simple_data.sql",
    "milestoning/tests/bitemporal_none_mapping.md": "milestoning/tests/bitemporal_none_data.sql",
    "milestoning/tests/bitemporal_single_mapping.md": "milestoning/tests/business_date_data.sql",
    "tests/mapping/join/advanced_join_mapping.md": "tests/mapping/join/advanced_join_data.sql",
    "tests/mapping/join/chained_joins_mapping.md": "tests/mapping/join/advanced_join_data.sql",
    "tests/mapping/distinct/distinct_mapping.md": "tests/mapping/distinct/distinct_data.sql",
    "tests/mapping/distinct/distinct_filter_mapping.md": "tests/mapping/distinct/distinct_data.sql",
    "tests/mapping/distinct/distinct_join_mapping.md": "tests/mapping/distinct/distinct_data.sql",
    "tests/mapping/classMappingFilterWithInnerJoin/inner_join_filter_mapping.md": "tests/simple_data.sql",
    "tests/mapping/classMappingFilterWithInnerJoin/inner_join_filter_source_view_mapping.md": "tests/simple_data.sql",
    "tests/mapping/classMappingFilterWithInnerJoin/inner_join_filter_target_view_mapping.md": "tests/simple_data.sql",
    "tests/mapping/classMappingFilterWithInnerJoin/inner_join_filter_view_to_view_mapping.md": "tests/simple_data.sql",
    "tests/mapping/distinct/distinct_dup_mapping.md": "tests/mapping/distinct/distinct_data.sql",
    "tests/mapping/distinct/distinct_denorm_mapping.md": "tests/mapping/distinct/distinct_data.sql",
}

DATA_SETS: dict[str, str] = {
    "tests/simple_mapping.md": "tests/simple_data.sql",
    "tests/simple_filter_mapping.md": "tests/simple_data.sql",
    "tests/view/view_mapping.md": "tests/simple_data.sql",
    "tests/view/view_union_mapping.md": "tests/simple_data.sql",
    "tests/view/view_on_view_union_mapping.md": "tests/simple_data.sql",
    "tests/view/view_with_joins_mapping.md": "tests/simple_data.sql",
    "tests/view/view_distinct_address_mapping.md": "tests/simple_data.sql",
    "tests/view/view_contact_mapping.md": "tests/simple_data.sql",
    "milestoning/tests/business_date_mapping.md": "milestoning/tests/business_date_data.sql",
    "milestoning/tests/business_snapshot_mapping.md": "milestoning/tests/business_snapshot_data.sql",
    "milestoning/tests/embedded_system_mapping.md": "milestoning/tests/embedded_system_data.sql",
    "milestoning/tests/processing_snapshot_mapping.md": "milestoning/tests/processing_snapshot_data.sql",
    "milestoning/tests/milestoning_mapping.md": "milestoning/tests/milestoning_data.sql",
    "tests/mapping/embedded/inline_product_mapping.md": "tests/mapping/embedded/inline_data.sql",
    "tests/mapping/embedded/inline_bond_detail_mapping.md": "tests/mapping/embedded/inline_data.sql",
    "tests/mapping/embedded/embedded_mapping.md": "tests/mapping/embedded/embedded_data.sql",
    "tests/mapping/embedded/denorm_mapping.md": "tests/mapping/embedded/denorm_data.sql",
    "tests/mapping/embedded/denorm_firm_mapping.md": "tests/mapping/embedded/denorm_data.sql",
    **_VARIANTS,
}

# The tests of a Pure file that are in the package ``meta::relational::tests::query`` run on the data of Legend's ``query::setUp``, which is the
# simple data and some rows more, whatever mapping they are of: the file names the data its tests run on, and that is the one of its specs.
FILE_DATA: dict[str, str] = {
    "functions/tests/testExists.pure": "tests/query/query_data.sql",
    "functions/tests/testSliceTakeLimitDrop.pure": "tests/query/query_data.sql",
    "tests/query/testWithFunction.pure": "tests/query/query_data.sql",
    "tests/query/testView.pure": "tests/query/query_data.sql",
    "functions/tests/testFilters.pure": "tests/query/query_data.sql",
}
