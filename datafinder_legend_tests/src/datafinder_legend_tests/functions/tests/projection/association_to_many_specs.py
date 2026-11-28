"""
Ported from legend-engine core_relational ``functions/tests/projection/testAssociationToMany.pure``.

Only the plain to-many projections and the exists() filter are ported. The qualified property is not (see the
coverage report). Mapping: tests/simple_mapping.md.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES

_SRC = "functions/tests/projection/testAssociationToMany.pure"

_PERSON_LOCATIONS = (
    'select "root".FIRSTNAME as "firstName", "locationtable_0".PLACE as "place" from personTable as "root" '
    'left outer join locationTable as "locationtable_0" on ("root".ID = "locationtable_0".PERSONID)'
)

ASSOCIATION_TO_MANY_PERSON_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testAssociationToManyColumnProtocolOneColumn", lambda f: f.find_all([f.first_name()])),
        ported("testAssociationToManyColumnProtocol", lambda f: f.find_all([f.first_name(), f.locations().place()])),
        ported("testAssociationToManyColumnProtocolWithDoc", lambda f: f.find_all([f.first_name(), f.locations().place()])),
        ported("testAssociationToMany", lambda f: f.find_all([f.first_name(), f.locations().place()])),
        not_supported("testQualifiedPropertyUsingColumnProtocol", f"{_SRC}::testQualifiedPropertyUsingColumnProtocol",
                    'select concat("root".FIRSTNAME, \' \', "root".LASTNAME) as "personName", "persontable_1".aggCol as "#30YrOldCoWorkers" from personTable as "root" left outer join (select "persontable_2".ID as ID, count(*) as aggCol from personTable as "persontable_2" left outer join firmTable as "firmtable_0" on ("firmtable_0".ID = "persontable_2".FIRMID) left outer join personTable as "persontable_3" on ("firmtable_0".ID = "persontable_3".FIRMID) where "persontable_3".AGE < 30 group by "persontable_2".ID) as "persontable_1" on ("root".ID = "persontable_1".ID) where concat("root".FIRSTNAME, \' \', "root".LASTNAME) = \'Peter Smith\'',
                    QUALIFIED_PROPERTIES),
        ported("testAssociationToManyWithQuery", lambda f: f.find_all([f.first_name(), f.locations().place()], f.locations(place="Hoboken").exists())),
    ],
)

ASSOCIATION_TO_MANY_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        ported("testAssociationToManyDeepTwo", lambda f: f.find_all([f.legal_name(), f.employees().first_name(),
                                                 f.employees().last_name(), f.employees().address().name(),
                                                 f.employees().address().name().alias("n2")])),
    ],
)
