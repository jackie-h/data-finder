"""
Ported from legend-engine core_relational ``tds/tests/testGroupBy.pure``.

Grouping a projection.
Mapping: tests/simple_mapping.md.
"""
from datafinder import constant, count_all, when
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported
from datafinder_legend_tests.legend import FLOAT_LITERAL_CAST

_SRC = "tds/tests/testGroupBy.pure"

TDS_GROUP_BY_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("simpleGroupByWithJoinStrings", lambda f: f.find_all([f.first_name(), f.last_name().join("*")]).group_by(f.first_name())),
        not_supported("simpleGroupDistinctCount", f"{_SRC}::simpleGroupDistinctCount",
                    'select concat("persontable_0".FIRSTNAME, \' \', "persontable_0".LASTNAME) as "sourceName", count(distinct("root".ID)) as "count" from interactionTable as "root" left outer join personTable as "persontable_0" on ("root".sourceId = "persontable_0".ID) group by "sourceName" order by "count" desc, "sourceName" asc',
                    QUALIFIED_PROPERTIES + ' Also: Interaction is not in the model, and its source name is a derived property'),
        not_supported("simpleGroupDistinctCountWithExtendedPrimitives", f"{_SRC}::simpleGroupDistinctCountWithExtendedPrimitives",
                    'select concat("persontable_0".FIRSTNAME, \' \', "persontable_0".LASTNAME) as "sourceName", count(distinct("root".ID)) as "count" from interactionTable as "root" left outer join personTable as "persontable_0" on ("root".sourceId = "persontable_0".ID) group by "sourceName" order by "count" desc, "sourceName" asc',
                    QUALIFIED_PROPERTIES + ' Also: Interaction is not in the model, and its source name is a derived property'),
        unsupported("testGroupByWithWavgAggregation", f"{_SRC}::testGroupByWithWavgAggregation",
                    'select dateadd(day, 1, "root".tradeDate) as "tradeDate", count("root".ID) as "ID count", (1.0 * sum("root".quantity * "root".weight)) / sum("root".weight) as "Trade Weighted Average" from weightedTradeTable as "root" group by "tradeDate" order by "tradeDate" asc',
                    'no weighted average aggregate'),
        unsupported("testGroupByWithMultipleWavgAggregation", f"{_SRC}::testGroupByWithMultipleWavgAggregation",
                    'select dateadd(day, 1, "root".tradeDate) as "tradeDate", count("root".ID) as "ID count", (1.0 * sum("root".quantity * "root".weight)) / sum("root".weight) as "Trade Weighted Average", (1.0 * sum("root".quantity * "root".weight2)) / sum("root".weight2) as "Trade Weighted Average1" from weightedTradeTable as "root" group by "tradeDate" order by "tradeDate" asc',
                    'no weighted average aggregate'),
    ],
)


GROUP_BY_TRADE_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testTDSGroupByPercentile", lambda f: f.find_all([f.product().name(),
                                     (f.quantity() + 2).percentile(0.9).alias("p1"),
                                     (f.quantity() + 2).percentile(0.5, ascending=False, continuous=False).alias("p2"),
                                     (f.quantity() + 2).percentile(0.75).alias("p3")])
                         .group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleFilterWithGroupByWithDistinct", lambda f: f.find_all([f.quantity()], (f.id_() < 4).and_(f.quantity() > 11)).distinct().group_by(lambda r: r.quantity).aggregate(qty=lambda r: r.quantity.count())),
        ported("simpleGroupBySum", lambda f: f.find_all([f.product().name(), f.quantity().sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByAggFuncAsVariable", lambda f: f.find_all([f.product().name(), f.quantity().sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByAverage", lambda f: f.find_all([f.product().name(), f.quantity().average()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByMax", lambda f: f.find_all([f.product().name(), f.quantity().max()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByMin", lambda f: f.find_all([f.product().name(), f.quantity().min()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        unsupported("simpleGroupByAggFuncNotStopFunc", f"{_SRC}::simpleGroupByAggFuncNotStopFunc",
                    'select "producttable_0".NAME as "prodName", case when count(distinct("producttable_0".NAME)) = 1 then max("producttable_0".NAME) else null end as "unique" from tradeTable as "root" left outer join productSchema.productTable as "producttable_0" on ("root".prodId = "producttable_0".ID) group by "prodName" order by "prodName" desc',
                    'no uniqueValueOnly aggregation'),
        ported("simpleGroupCount", lambda f: f.find_all([f.product().name(), count_all()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupCountUsingVariables", lambda f: f.find_all([f.product().name(), count_all()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByTwo", lambda f: f.find_all([f.product().name(), count_all(), f.quantity().sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupConstantAggregates", lambda f: f.find_all([f.product().name(), constant(1).sum(), count_all()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByAnd", lambda f: f.find_all([f.product().name(), (f.quantity() > 20).all()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("simpleGroupByOr", lambda f: f.find_all([f.product().name(), (f.quantity() > 50).any()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("GroupByWithMapFnConstant", lambda f: f.find_all([f.product().name(), (f.quantity() * 3).sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("GroupByWithMapFnColumns", lambda f: f.find_all([f.product().name(), (f.quantity() * f.quantity()).sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
        ported("GroupByWithIfInMap", lambda f: f.find_all([f.product().name(), when(f.quantity() > 2.0).then(f.quantity()).otherwise(f.quantity() / 2).sum()]).group_by(f.product().name()).order_by(f.product().name().descending())),
    ],
)


GROUP_BY_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testTDSGroupByEmptyColsNonTerminalOperation", lambda f: f.find_all([f.legal_name().alias("Legal Name")]).aggregate(**{"Firm Count": lambda r: count_all()}).filter(lambda r: getattr(r, "Firm Count") > 10)),
        ported("simpleGroupByWithAssociationWithJoinStrings", lambda f: f.find_all([f.legal_name(), f.employees().last_name().join("*")]).group_by(f.legal_name())),
        ported("groupByAfterASortOnColumnInGroupBy", lambda f: f.find_all([f.legal_name(), f.employees().last_name().join("*")]).group_by(f.legal_name()).order_by(f.legal_name().ascending())),
        ported("groupByAfterASortOnColumnNotInGroupBy", lambda f: f.find_all([f.legal_name().alias("legalName"), f.employees().last_name().alias("lastName")]).order_by(f.employees().last_name().ascending()).group_by(lambda r: r.legalName).aggregate(lastNames=lambda r: r.lastName.join("*"))),
        ported("groupByAfterConcatenate", lambda f: f.find_all([f.legal_name().alias("legalName"), f.employees().last_name().alias("lastName")]).concatenate(f.find_all([f.legal_name().alias("legalName"), f.employees().last_name().alias("lastName")]), all=True).distinct().group_by(lambda r: r.legalName).aggregate(lastNamesCount=lambda r: r.lastName.count_distinct())),
        ported("testTDSGroupByEmptyColsTerminalOperation", lambda f: f.find_all([count_all()])),
        ported("testTDSGroupByIsDistinct", lambda f: f.find_all([f.legal_name(), (f.employees().first_name().count_distinct() == f.employees().first_name().count()).alias("FirstNameIsDistinct"), (f.employees().last_name().count_distinct() == f.employees().last_name().count()).alias("LastNameIsDistinct")]).group_by(f.legal_name()).order_by(f.legal_name().descending())),
    ],
)
