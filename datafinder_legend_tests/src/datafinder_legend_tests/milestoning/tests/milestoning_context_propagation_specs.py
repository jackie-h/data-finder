"""
Ported from legend-engine core_relational ``milestoning/tests/testMilestoningContextPropagation.pure``.

Recorded as unsupported: the finder cannot express these yet.
Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported
from datafinder_legend_tests.legend import TYPED_DATE_LITERAL

_SRC = "milestoning/tests/testMilestoningContextPropagation.pure"


MILESTONING_CONTEXT_PROPAGATION_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testExtraColumnsAreNotAppliedToIntermediateMilestonedJoinTables", f"{_SRC}::testExtraColumnsAreNotAppliedToIntermediateMilestonedJoinTables",
                    'select "productdescriptiontable_0".description as "stockProductName" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-08-15\' and "producttable_0".thru_z > DATE\'2015-08-15\') left outer join (select "stockproducttable_1".id as id from StockProductTable as "stockproducttable_1" where "stockproducttable_1".from_z <= DATE\'2015-08-15\' and "stockproducttable_1".thru_z > DATE\'2015-08-15\') as "stockproducttable_0" on ("producttable_0".id = "stockproducttable_0".id) left outer join ProductDescriptionTable as "productdescriptiontable_0" on ("stockproducttable_0".id = "productdescriptiontable_0".id)',
                    'a property mapped to a column of a joined table, through a chain of joins (stockProductName, a name read through bridge tables): a mapping property is a column of its own table'),
        unsupported("testMilestoningFiltersPropogatedToDataTypePropertiesFromAllInProject", f"{_SRC}::testMilestoningFiltersPropogatedToDataTypePropertiesFromAllInProject",
                    'select "root".name as "name", "productclassificationtable_0".type as "classificationType" from ProductTable as "root" left outer join ProductClassificationTable as "productclassificationtable_0" on ("root".type = "productclassificationtable_0".type and "productclassificationtable_0".from_z <= DATE\'2015-10-16\' and "productclassificationtable_0".thru_z > DATE\'2015-10-16\') where "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'enumeration mappings (classificationType maps the code STOCK to an enumeration, and the other codes to nothing)'),
        unsupported("testLatestMilestoningFiltersPropogatedToDataTypePropertiesFromAllInProject", f"{_SRC}::testLatestMilestoningFiltersPropogatedToDataTypePropertiesFromAllInProject",
                    'select "root".name as "name", "productclassificationtable_0".type as "classificationType" from ProductTable as "root" left outer join ProductClassificationTable as "productclassificationtable_0" on ("root".type = "productclassificationtable_0".type and "productclassificationtable_0".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\') where "root".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\'',
                    'enumeration mappings (classificationType maps the code STOCK to an enumeration, and the other codes to nothing) and %latest'),
        unsupported("testMilestoningFiltersPropogatedFromAllThroughFilterToDataTypePropertiesInProject", f"{_SRC}::testMilestoningFiltersPropogatedFromAllThroughFilterToDataTypePropertiesInProject",
                    'select "root".name as "name", "productclassificationtable_0".type as "classificationType" from ProductTable as "root" left outer join ProductClassificationTable as "productclassificationtable_0" on ("root".type = "productclassificationtable_0".type and "productclassificationtable_0".from_z <= DATE\'2015-10-16\' and "productclassificationtable_0".thru_z > DATE\'2015-10-16\') where "root".name is distinct from \'\' and "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'enumeration mappings (classificationType maps the code STOCK to an enumeration, and the other codes to nothing)'),
        unsupported("testMilestoningFiltersUsedOnIntermediateJoinOnlyFromAllToNonTemporalClassMappedToTemporalTableWithFilter", f"{_SRC}::testMilestoningFiltersUsedOnIntermediateJoinOnlyFromAllToNonTemporalClassMappedToTemporalTableWithFilter",
                    'select "root".id as "name", "cancelactivitiestable_0".created_by as "classificationType" from ProductTable as "root" left outer join (select "cancelactivitiestable_1".productId as productId, "newactivityinfotable_0".created_by as created_by from CancelActivitiesTable as "cancelactivitiestable_1" inner join NewActivityInfoTable as "newactivityinfotable_0" on ("cancelactivitiestable_1".productId = "newactivityinfotable_0".productId) where "newactivityinfotable_0".productId > 0 and "cancelactivitiestable_1".from_z <= DATE\'2015-10-16\' and "cancelactivitiestable_1".thru_z > DATE\'2015-10-16\') as "cancelactivitiestable_0" on ("root".id = "cancelactivitiestable_0".productId) where "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'an inner join in a chain of joins (a property mapped through a path that has an inner join), and a class mapping filter'),
        unsupported("testMilestoningFiltersOnIntermediateInnerJoins", f"{_SRC}::testMilestoningFiltersOnIntermediateInnerJoins",
                    'select "root".id as "name", "cancelactivitiestable_0".created_by as "cancelProductActivityCreatedBy" from ProductTable as "root" left outer join (select "cancelactivitiestable_1".productId as productId, "newactivityinfotable_0".created_by as created_by from CancelActivitiesTable as "cancelactivitiestable_1" inner join NewActivityInfoTable as "newactivityinfotable_0" on ("cancelactivitiestable_1".productId = "newactivityinfotable_0".productId) where "newactivityinfotable_0".from_z <= DATE\'2015-10-16\' and "newactivityinfotable_0".thru_z > DATE\'2015-10-16\' and "cancelactivitiestable_1".from_z <= DATE\'2015-10-16\' and "cancelactivitiestable_1".thru_z > DATE\'2015-10-16\') as "cancelactivitiestable_0" on ("root".id = "cancelactivitiestable_0".productId) where "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'an inner join in a chain of joins (a property mapped through a path that has an inner join)'),
        unsupported("testMilestoningContextNotPropogatedThroughNonTemporalPropertiesFromAll", f"{_SRC}::testMilestoningContextNotPropogatedThroughNonTemporalPropertiesFromAll",
                    'select "root".id as "name", "systemdescriptiontable_0".description as "sysDescription" from ProductTable as "root" left outer join SystemTable as "systemtable_0" on ("root".referenceSystemName = "systemtable_0".name) left outer join SystemDescriptionTable as "systemdescriptiontable_0" on ("systemtable_0".name = "systemdescriptiontable_0".systemName) where "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'all versions of a milestoned property (systemDescriptionAllVersions): range queries over a milestoned property are not supported'),
        unsupported("testMilestoningContextWithLatestDateNotPropogatedThroughNonTemporalPropertiesFromAll", f"{_SRC}::testMilestoningContextWithLatestDateNotPropogatedThroughNonTemporalPropertiesFromAll",
                    'select "root".id as "name", "systemdescriptiontable_0".description as "sysDescription" from ProductTable as "root" left outer join SystemTable as "systemtable_0" on ("root".referenceSystemName = "systemtable_0".name) left outer join SystemDescriptionTable as "systemdescriptiontable_0" on ("systemtable_0".name = "systemdescriptiontable_0".systemName) where "root".thru_z = TIMESTAMP\'9999-12-31 00:00:00.0000\'',
                    'all versions of a milestoned property (systemDescriptionAllVersions): range queries over a milestoned property are not supported and %latest'),
        unsupported("testMilestoningContextNotPropogatedThroughNonTemporalPropertiesFromMilestonedQualifiedProperty", f"{_SRC}::testMilestoningContextNotPropogatedThroughNonTemporalPropertiesFromMilestonedQualifiedProperty",
                    'select "root".id as "name", "systemdescriptiontable_0".description as "sysDescription" from OrderTable as "root" left outer join ProductTable as "producttable_0" on ("root".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-10-16\' and "producttable_0".thru_z > DATE\'2015-10-16\') left outer join SystemTable as "systemtable_0" on ("producttable_0".referenceSystemName = "systemtable_0".name) left outer join SystemDescriptionTable as "systemdescriptiontable_0" on ("systemtable_0".name = "systemdescriptiontable_0".systemName)',
                    'all versions of a milestoned property (systemDescriptionAllVersions): range queries over a milestoned property are not supported'),
        unsupported("testMilestoneDateNotPropogatedThroughNonMilestonedType", f"{_SRC}::testMilestoneDateNotPropogatedThroughNonMilestonedType",
                    'select "root".id as "id" from ProductTable as "root" left outer join SystemTable as "systemtable_0" on ("root".referenceSystemName = "systemtable_0".name) left outer join SystemDescriptionTable as "systemdescriptiontable_0" on ("systemtable_0".name = "systemdescriptiontable_0".systemName and "systemdescriptiontable_0".from_z <= DATE\'2014-10-17\' and "systemdescriptiontable_0".thru_z > DATE\'2014-10-17\') where "systemdescriptiontable_0".description = \'SYS1 description 1-v1\' and "root".from_z <= DATE\'2015-10-16\' and "root".thru_z > DATE\'2015-10-16\'',
                    'a navigation to a class that is not milestoned, given a date (systemDescription(%2014-10-17)), through a filter'),
        not_supported("testDatePropagationWithInheritance", f"{_SRC}::testDatePropagationWithInheritance",
                    'select "ordertable_1".aggCol as "classificationDescription" from OrderTable as "root" left outer join (select "ordertable_2".id as id, listagg("productclassificationtable_0".type_description, \'\') as aggCol from OrderTable as "ordertable_2" left outer join ProductTable as "producttable_0" on ("ordertable_2".prodFk = "producttable_0".id and "producttable_0".from_z <= DATE\'2015-08-14\' and "producttable_0".thru_z > DATE\'2015-08-14\') left outer join (select "productclassificationtable_0".type as type, "productclassificationtable_0".type_description as type_description from ProductClassificationTable as "productclassificationtable_0" where "productclassificationtable_0".from_z <= DATE\'2015-08-14\' and "productclassificationtable_0".thru_z > DATE\'2015-08-14\') as "productclassificationtable_0" on ("producttable_0".type = "productclassificationtable_0".type) group by "ordertable_2".id) as "ordertable_1" on ("root".id = "ordertable_1".id)',
                    QUALIFIED_PROPERTIES),
    ],
)


PROPAGATION_EXISTS_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testMilestoneDatePropogationThruExistsIsIndenpendentOfDateManipulationWithinTheFilter", lambda f: f.find_all("2015-10-16", None, [f.id_(), f.classification().type_()], f.classification(business_date="2015-10-15", type="STOCK").exists())),
    ],
)


PROPAGATION_PRODUCT_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testMilestoneDatePropogationThruFilterIsIndenpendentOfDateManipulationWithinTheFilter", lambda f: f.find_all("2015-10-16", None, [f.id_(), f.classification().type_()], f.classification(business_date="2015-10-15").type_().eq("STOCK"))),
        ported("testMilestoneDatePropogationFromTypeQueryThroughFilterToNoArgMilestonedQpInProject", lambda f: f.find_all("2015-10-16", None, [f.classification().type_()], f.classification().type_().eq("STOCK"))),
        ported("testMilestoneDatePropogationFromTypeQueryDoesNotOverrideThatSpecifiedAsArgToMilestonedQpInProject", lambda f: f.find_all("2015-10-16", None, [f.classification(business_date="2018-10-16").type_()], f.classification(business_date="2017-10-16").type_().eq("STOCK"))),
        ported("testMilestoneDatePropogationFromTypeQueryToProjectIsNotOverridenBySamePropertyUsedInFilterWithDifferentDateArguments", lambda f: f.find_all("2015-10-16", None, [f.classification().type_()], f.classification(business_date="2017-10-16").type_().eq("STOCK"))),
        ported("testMilestoningContextPropagatedThroughFilterToNoArgMilestonedQualifiedPropertyInProjectPath", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().description()], f.name().ne(""))),
        ported("testMilestoningContextPropagatedFromMilestoningQualifiedPropertyWithArgToNoArgMilestonedQualifiedPropertyInProjectPath", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification(business_date="2016-10-16").exchange().name()], f.name().ne(""))),
        ported("testMilestoningContextPropagatedUsingVariableInProjectPath", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().description()])),
        ported("testMilestoningContextPropagatedUsingVariableInProject", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().description()])),
        ported("testMilestoningContextPropagatedUsingConstantInProjectMoveLetInBlock", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().description()])),
    ],
)

PROPAGATION_ORDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testMilestoningContextIsPropogatedThroughAutoMap", lambda f: f.find_all([f.id_(), f.product(business_date="2015-8-15").classification().description()])),
        ported("testMilestoningFiltersAppliedToIntermediateMilestonedJoinTablesWhereTargetTypeIsTemporalAndTargetMainTableIsNotMilestoned", lambda f: f.find_all([f.system_a_description(business_date="2015-8-14").description()])),
    ],
)


MILESTONING_CONTEXT_PROPAGATION_EMBEDDED_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/embedded_system_mapping.md",
    expectations=[
        ported("testMilestoningFiltersAppliedToIntermediateMilestonedJoinTablesWhereSourceIsEmbeddedTargetTypeIsNonTemporalAndTargetMainTableIsNotMilestoned", lambda f: f.find_all("2015-10-16", None, [f.classification().system().name()])),
        ported("testCurrentMappingPropagationThroughMilestonedQualifiedPropertyWithEmbeddedLeftSideToSubsequentPropertyInProjectPath", lambda f: f.find_all("2015-10-16", None, [f.name(), f.classification().system().name()])),
    ],
)


MILESTONING_CONTEXT_PROPAGATION_PRODUCT_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/propagation_mapping.md",
    expectations=[
        ported("testMilestoningFiltersNotPropogatedFromAllToNonTemporalClassMappedToTemporalTable", lambda f: f.find_all("2015-10-16", None, [f.id_().alias("name"), f.new_activity().created_by().alias("classificationType")])),
        ported("testMilestoningFiltersUsedOnIntermediateJoinOnlyFromAllToNonTemporalClassMappedToTemporalTable", lambda f: f.find_all("2015-10-16", None, [f.id_().alias("name"), f.cancel_activity().created_by().alias("classificationType")])),
    ],
)


MILESTONING_CONTEXT_PROPAGATION_PRODUCT_BD_SPECS = FinderSpec(
    finder_name="ProductFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testMilestoneDatePropogationFromTypeQueryToNoArgMilestonedQpInMapFollowedByProjectOnDataTypeProperty", lambda f: f.find_all("2015-10-16", None, [f.classification().type_().alias("productClassificationType")], f.classification().type_().is_not_none())),
        ported("testMilestoneDatePropogationFromTypeQueryThroughNoArgMilestonedQpInMapWhereSubsequentProjectOverrides", lambda f: f.find_all("2015-10-16", None, [f.classification().description().alias("productClassificationDescription"), f.classification().exchange(business_date="2014-01-15").name().alias("productClassificationExchangeName")], f.classification().type_().is_not_none())),
    ],
)


MILESTONING_CONTEXT_PROPAGATION_ORDER_BD_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoning/tests/business_date_mapping.md",
    expectations=[
        ported("testMilestoningContextIsPropogatedThroughSubType", lambda f: f.find_all([f.id_().alias("orderId"), f.product(business_date="2015-08-15").classification().description().alias("classificationDescription")])),
    ],
)
