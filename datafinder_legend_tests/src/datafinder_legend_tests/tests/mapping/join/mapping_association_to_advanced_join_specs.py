"""
Ported from legend-engine core_relational ``tests/mapping/join/testMappingAssociationToAdvancedJoin.pure``.

Three are ported, on the mappings below. The rest are recorded as unsupported: the finder cannot express them yet.
"""
from datafinder_examples_tests.spec import FinderSpec

from datafinder_legend_tests.legend import not_supported, ported, QUALIFIED_PROPERTIES, unsupported

_SRC = "tests/mapping/join/testMappingAssociationToAdvancedJoin.pure"


ADVANCED_JOIN_PERSON_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/mapping/join/advanced_join_mapping.md",
    expectations=[
        ported("testProjectOfTypeMadeOfMultipleJoinsOnlyIncludesJoinsRequiredForProjectedColumns", lambda f: f.find_all([f.first_name()])),
        ported("testProjectOfTypeMadeOfMultipleJoinsWithFilterOnlyIncludesJoinsRequiredForProjectedColumns", lambda f: f.find_all([f.first_name()], f.first_name().eq("John"))),
    ],
)

CHAINED_JOINS_FIRM_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file="tests/mapping/join/chained_joins_mapping.md",
    expectations=[
        ported("testChainedOuterJoinsMerge", lambda f: f.find_all([f.employees().first_name(), f.legal_name(), f.employees().last_name()])),
    ],
)

MAPPING_ASSOCIATION_TO_ADVANCED_JOIN_SPECS = FinderSpec(
    finder_name="PersonFinder",
    mapping_file="tests/simple_mapping.md",
    expectations=[
        unsupported("testChainedInnerJoinsMerge", f"{_SRC}::testChainedInnerJoinsMerge",
                    'select "firmpersonbridgetable_0".FIRSTNAME as "firstname", "root".LEGALNAME as "firm", "firmpersonbridgetable_0".LASTNAME as "lastname" from firmTable as "root" left outer join (select "firmpersonbridgetable_1".FIRM_ID as FIRM_ID, "persontable_0".FIRSTNAME as FIRSTNAME, "persontable_0".LASTNAME as LASTNAME from firmPersonBridgeTable as "firmpersonbridgetable_1" inner join personTable as "persontable_0" on ("persontable_0".ID = "firmpersonbridgetable_1".PERSON_ID)) as "firmpersonbridgetable_0" on ("root".ID = "firmpersonbridgetable_0".FIRM_ID)',
                    'an inner join in a chain of joins: Legend reads the chain through a derived table of the joined tables'),
        unsupported("testChainedInnerJoinsWithFilterMerge", f"{_SRC}::testChainedInnerJoinsWithFilterMerge",
                    'select "firmpersonbridgetable_0".FIRSTNAME as "firstname", "root".LEGALNAME as "firm", "firmpersonbridgetable_0".LASTNAME as "lastname" from firmTable as "root" left outer join (select "firmpersonbridgetable_1".FIRM_ID as FIRM_ID, "persontable_0".FIRSTNAME as FIRSTNAME, "persontable_0".LASTNAME as LASTNAME from firmPersonBridgeTable as "firmpersonbridgetable_1" inner join personTable as "persontable_0" on ("persontable_0".ID = "firmpersonbridgetable_1".PERSON_ID)) as "firmpersonbridgetable_0" on ("root".ID = "firmpersonbridgetable_0".FIRM_ID) where "root".LEGALNAME = \'Firm C\'',
                    'an inner join in a chain of joins: Legend reads the chain through a derived table of the joined tables'),
        unsupported("testConvertToStringH2", f"{_SRC}::testConvertToStringH2",
                    'select "accounttable_0".name as "name" from tradeTable as "root" left outer join accountTable as "accounttable_0" on (cast("root".accountID as varchar(128)) = "accounttable_0".ID)',
                    'a function in a join: the key is cast(accountID as varchar(128)); a join condition cannot hold a function yet'),
        unsupported("testChainedOuterJoinsWithFilterInproject", f"{_SRC}::testChainedOuterJoinsWithFilterInproject",
                    'select "root".LEGALNAME as "firm", "persontable_0".EXTRAINFO as "extrainfo" from firmTable as "root" left outer join (select "persontable_1".FIRMID as FIRMID, "persontable_1".FLAG as FLAG, "personextensiontable_1".EXTRAINFO as EXTRAINFO from personTable as "persontable_1" left outer join MiddleTable as "middletable_0" on ("persontable_1".ID = "middletable_0".ID) left outer join personExtensionTable as "personextensiontable_0" on ("middletable_0".LINKID = "personextensiontable_0".ID and "middletable_0".LINKID <> 999999999 and "personextensiontable_0".ID <> -99999999) left outer join MiddleTable as "middletable_1" on ("persontable_1".ID = "middletable_1".ID) left outer join personExtensionTable as "personextensiontable_1" on ("middletable_1".LINKID = "personextensiontable_1".ID and "middletable_1".LINKID <> 999999999 and "personextensiontable_1".ID <> -99999999) where "personextensiontable_0".AGE is not null and "personextensiontable_0".AGE < 10 and "persontable_1".FLAG is not null) as "persontable_0" on ("root".ID = "persontable_0".FIRMID and "root".FLAG is null and "persontable_0".FLAG is not null) where "root".LEGALNAME = \'Firm C\'',
                    'a property mapped to a column of a joined table (extraInformation, read through MiddleTable and personExtensionTable, whose join conditions are constants): a mapping property is a column of its own table; the mapping (advancedRelationalMapping3) is not loaded'),
        not_supported("testChainedOuterJoinsWithQualifierInproject", f"{_SRC}::testChainedOuterJoinsWithQualifierInproject",
                    'select "root".LEGALNAME as "firm", "persontable_0".LASTNAME as "lastname", "persontable_2".AGE as "age" from firmTable as "root" left outer join (select "persontable_1".FIRMID as FIRMID, "persontable_1".FLAG as FLAG, "persontable_1".LASTNAME as LASTNAME from personTable as "persontable_1" left outer join MiddleTable as "middletable_0" on ("persontable_1".ID = "middletable_0".ID) left outer join personExtensionTable as "personextensiontable_0" on ("middletable_0".LINKID = "personextensiontable_0".ID and "middletable_0".LINKID <> 999999999 and "personextensiontable_0".ID <> -99999999) where "personextensiontable_0".AGE < 10 and "persontable_1".FLAG is not null) as "persontable_0" on ("root".ID = "persontable_0".FIRMID and "root".FLAG is null and "persontable_0".FLAG is not null) left outer join (select "persontable_1".FIRMID as FIRMID, "persontable_1".FLAG as FLAG, "personextensiontable_1".AGE as AGE from personTable as "persontable_1" left outer join MiddleTable as "middletable_0" on ("persontable_1".ID = "middletable_0".ID) left outer join personExtensionTable as "personextensiontable_0" on ("middletable_0".LINKID = "personextensiontable_0".ID and "middletable_0".LINKID <> 999999999 and "personextensiontable_0".ID <> -99999999) left outer join MiddleTable as "middletable_1" on ("persontable_1".ID = "middletable_1".ID) left outer join personExtensionTable as "personextensiontable_1" on ("middletable_1".LINKID = "personextensiontable_1".ID and "middletable_1".LINKID <> 999999999 and "personextensiontable_1".ID <> -99999999) where "personextensiontable_0".AGE < 10 and "persontable_1".FLAG is not null) as "persontable_2" on ("root".ID = "persontable_2".FIRMID and "root".FLAG is null and "persontable_2".FLAG is not null) where "root".LEGALNAME = \'Firm C\'',
                    QUALIFIED_PROPERTIES + ' Also: a qualified property on a to-many step, which Legend reads through a derived table of the filtered rows'),
        not_supported("testChainedInnerJoinsWithQualifierInGroupBy", f"{_SRC}::testChainedInnerJoinsWithQualifierInGroupBy",
                    'select count("firmpersonbridgetable_0".EXTRAINFO) as "count" from firmTable as "root" left outer join (select "firmpersonbridgetable_0".FIRM_ID as FIRM_ID, "persontable_0".LASTNAME as LASTNAME, "persontable_0".ID as ID, "personextensiontable_0".EXTRAINFO as EXTRAINFO from firmPersonBridgeTable as "firmpersonbridgetable_0" inner join personTable as "persontable_0" on ("persontable_0".ID = "firmpersonbridgetable_0".PERSON_ID) left outer join MiddleTable as "middletable_0" on ("persontable_0".ID = "middletable_0".ID) left outer join personExtensionTable as "personextensiontable_0" on ("middletable_0".LINKID = "personextensiontable_0".ID and "middletable_0".LINKID <> 999999999 and "personextensiontable_0".ID <> -99999999) where "persontable_0".LASTNAME = \'Firm X\') as "firmpersonbridgetable_0" on ("firmpersonbridgetable_0".LASTNAME = "root".LEGALNAME and "firmpersonbridgetable_0".LASTNAME = \'Firm X\' and "root".ID = "firmpersonbridgetable_0".FIRM_ID) where "root".LEGALNAME = \'Firm X\'',
                    QUALIFIED_PROPERTIES + ' Also: an inner join in a chain of joins, and a qualified property'),
    ],
)
