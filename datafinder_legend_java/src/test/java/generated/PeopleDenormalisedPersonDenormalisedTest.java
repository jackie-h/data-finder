package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/people_denormalised/person_denormalised: do not edit.
public class PeopleDenormalisedPersonDenormalisedTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("people_denormalised");
    }

    @Test
    public void t_embedded_properties_are_read_from_the_row() throws Exception {
        LegendHarness.assertRows("people_denormalised/expected/person_denormalised/embedded_properties_are_read_from_the_row.csv", LegendHarness.run("people_denormalised/models/people_denormalised_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[FirstName: x|$x.firstName, 'Address Name': x|$x.address.name, 'Firm LegalName': x|$x.firm.legalName, 'Firm Address Name': x|$x.firm.address.name])\n}\n", "people_denormalised/person_denormalised/embedded_properties_are_read_from_the_row"), false, false);
    }

    @Test
    public void t_filter_on_a_nested_embedded_property() throws Exception {
        LegendHarness.assertRows("people_denormalised/expected/person_denormalised/filter_on_a_nested_embedded_property.csv", LegendHarness.run("people_denormalised/models/people_denormalised_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->filter(x|$x.firm.address.name->endsWith('west'))->project(~[FirstName: x|$x.firstName])\n}\n", "people_denormalised/person_denormalised/filter_on_a_nested_embedded_property"), false, false);
    }

    @Test
    public void t_filter_on_an_embedded_property() throws Exception {
        LegendHarness.assertRows("people_denormalised/expected/person_denormalised/filter_on_an_embedded_property.csv", LegendHarness.run("people_denormalised/models/people_denormalised_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->filter(x|($x.firm.legalName == 'Firm A'))->project(~[FirstName: x|$x.firstName, 'Firm Address Name': x|$x.firm.address.name])\n}\n", "people_denormalised/person_denormalised/filter_on_an_embedded_property"), false, false);
    }

    @Test
    public void t_group_by_an_embedded_property() throws Exception {
        LegendHarness.assertRows("people_denormalised/expected/person_denormalised/group_by_an_embedded_property.csv", LegendHarness.run("people_denormalised/models/people_denormalised_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~['Firm LegalName': x|$x.firm.legalName, _1: x|if($x.address.name->startsWith('1'), |1, |0)])->groupBy(~['Firm LegalName'], ~['Sum Expression': x|$x._1 : y|$y->sum()])->sort([ascending(~'Firm LegalName')])\n}\n", "people_denormalised/person_denormalised/group_by_an_embedded_property"), true, false);
    }
}
