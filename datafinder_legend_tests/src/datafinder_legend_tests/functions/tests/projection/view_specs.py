"""
Ported from legend-engine core_relational ``functions/tests/projection/testView.pure``.

Properties mapped through database views. A view is a ``Query`` section of the mapping (tests/view/view_mapping.md); the tests of a union of views and of a
view on a view have a mapping of their own.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES

_SRC = "functions/tests/projection/testView.pure"

VIEW_ACCOUNT_SPECS = FinderSpec(
    finder_name="AccountFinder",
    mapping_file="tests/view/view_mapping.md",
    expectations=[
        ported("testJoinToView", lambda f: f.find_all([f.name().alias("accountName"), f.orders().id_().alias("tradeId"), f.orders().pnl().alias("pnl")])),
        not_supported("testJoinThroughView", f"{_SRC}::testJoinThroughView",
                    'select "root".name as "accountName", "ordertable_0".ID as "tradeId", concat("persontable_0".FIRSTNAME, \' \', "persontable_0".LASTNAME) as "pnl" from accountTable as "root" left outer join orderTable as "ordertable_0" on ("ordertable_0".accountID = "root".ID) left outer join (select distinct "root".ORDER_ID as ORDER_ID, "root".pnl as pnl, "accounttable_1".ID as accountId, "salespersontable_0".NAME as supportContact, "salespersontable_0".PERSON_ID as supportContactId from orderPnlTable as "root" left outer join orderTable as "ordertable_1" on ("root".ORDER_ID = "ordertable_1".ID) left outer join accountTable as "accounttable_1" on ("ordertable_1".accountID = "accounttable_1".ID) left outer join salesPersonTable as "salespersontable_0" on ("ordertable_1".accountID = "salespersontable_0".ACCOUNT_ID) where "root".pnl > 0) as "orderpnlview_0" on ("orderpnlview_0".ORDER_ID = "ordertable_0".ID) left outer join personTable as "persontable_0" on ("orderpnlview_0".supportContactId = "persontable_0".ID)',
                    QUALIFIED_PROPERTIES),
        ported("testAssnToViewWithGroupBy", lambda f: f.find_all([f.name().alias("accountName"), f.account_pnl().pnl().alias("pnl")])),
    ],
)

VIEW_ORDER_PNL_SPECS = FinderSpec(
    finder_name="OrderPnlFinder",
    mapping_file="tests/view/view_mapping.md",
    expectations=[
        ported("testViewAllOneSimpleProperty", lambda f: f.find_all([f.pnl()])),
    ],
)

VIEW_ACCOUNT_PNL_SPECS = FinderSpec(
    finder_name="AccountPnlFinder",
    mapping_file="tests/view/view_mapping.md",
    expectations=[
        ported("testViewWithGroupBy", lambda f: f.find_all([f.account().name().alias("accountName"), f.pnl().alias("pnl")])),
    ],
)

VIEW_INTERACTION_SPECS = FinderSpec(
    finder_name="InteractionFinder",
    mapping_file="tests/view/view_mapping.md",
    expectations=[
        ported("testProjectionOfPropertyJoinedToViewWithGroupByAndFilter",
               lambda f: f.find_all([f.id_(), f.longest_interaction_between_source_and_target()],
                                    f.longest_interaction_between_source_and_target() > 1)),
    ],
)

VIEW_UNION_SPECS = FinderSpec(
    finder_name="OrderPnlFinder",
    mapping_file="tests/view/view_union_mapping.md",
    expectations=[
        ported("testUnionOnViewsMapping", lambda f: f.find_all([f.order().id_().alias("orderId"), f.pnl().alias("pnl")])),
    ],
)

VIEW_ON_VIEW_SPECS = FinderSpec(
    finder_name="OrderPnlFinder",
    mapping_file="tests/view/view_on_view_union_mapping.md",
    expectations=[
        ported("testViewOnView", lambda f: f.find_all([f.order().id_().alias("orderId"), f.pnl().alias("pnl")])),
    ],
)
