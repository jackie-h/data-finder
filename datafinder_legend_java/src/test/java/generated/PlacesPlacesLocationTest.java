package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/places/places_location: do not edit.
public class PlacesPlacesLocationTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("places");
    }

    @Test
    public void t_a_filter_on_a_navigation_to_one_leaves_the_others_without_it() throws Exception {
        LegendHarness.assertRows("places/expected/places_location/a_filter_on_a_navigation_to_one_leaves_the_others_without_it.csv", LegendHarness.run("###Pure\nClass spec::Person\n{\n  id: Integer[1];\n  name: String[1];\n}\n\nClass spec::Region\n{\n  id: Integer[1];\n  name: String[1];\n}\n\nClass spec::Location\n{\n  id: Integer[1];\n  place: String[1];\n  visits: Integer[1];\n}\n\nAssociation spec::PersonLocation\n{\n  person: spec::Person[0..1];\n  locations: spec::Location[*];\n}\n\nAssociation spec::LocationRegion\n{\n  region: spec::Region[0..1];\n  locations: spec::Location[*];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema geo\n  (\n    Table people\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200)\n    )\n    Table regions\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200)\n    )\n    Table locations\n    (\n      id INTEGER PRIMARY KEY,\n      place VARCHAR(200),\n      visits INTEGER,\n      person_id INTEGER,\n      region_id INTEGER\n    )\n  )\n  Join PersonLocation_1(geo.locations.person_id = geo.people.id)\n  Join LocationRegion_1(geo.locations.region_id = geo.regions.id)\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Person: Relational\n  {\n    id: [spec::DB]geo.people.id,\n    name: [spec::DB]geo.people.name\n  }\n  spec::Region: Relational\n  {\n    id: [spec::DB]geo.regions.id,\n    name: [spec::DB]geo.regions.name\n  }\n  spec::Location: Relational\n  {\n    id: [spec::DB]geo.locations.id,\n    place: [spec::DB]geo.locations.place,\n    visits: [spec::DB]geo.locations.visits\n  }\n  spec::PersonLocation: Relational\n  {\n    AssociationMapping\n    (\n      person: [spec::DB]@PersonLocation_1,\n      locations: [spec::DB]@PersonLocation_1\n    )\n  }\n  spec::LocationRegion: Relational\n  {\n    AssociationMapping\n    (\n      region: [spec::DB]@LocationRegion_1,\n      locations: [spec::DB]@LocationRegion_1\n    )\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Location.all()->project(~[Id: x|$x.id, 'Person Name': x|$x.person->filter(each|($each.name == 'Ann')).name])->sort([ascending(~Id)])\n}\n", "places/places_location/a_filter_on_a_navigation_to_one_leaves_the_others_without_it"), true);
    }
}
