package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/join_conditions/join_conditions_person: do not edit.
public class JoinConditionsJoinConditionsPersonTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("join_conditions");
    }

    @Test
    public void t_a_condition_on_one_hop_of_a_property_mapped_through_another_table() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_person/a_condition_on_one_hop_of_a_property_mapped_through_another_table.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Id: x|$x.id, 'Activefirms LegalName': x|$x.activeFirms.legalName])->sort([ascending(~Id), ascending(~'Activefirms LegalName')])\n}\n", "join_conditions/join_conditions_person/a_condition_on_one_hop_of_a_property_mapped_through_another_table"), true, false);
    }

    @Test
    public void t_a_condition_with_an_or_group_and_string_literals() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_person/a_condition_with_an_or_group_and_string_literals.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Id: x|$x.id, 'Firmifpeterorjohn LegalName': x|$x.firmIfPeterOrJohn.legalName])->sort([ascending(~Id)])\n}\n", "join_conditions/join_conditions_person/a_condition_with_an_or_group_and_string_literals"), true, false);
    }

    @Test
    public void t_the_same_condition_reads_the_same_from_the_other_end() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_person/the_same_condition_reads_the_same_from_the_other_end.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Person.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Person.all()->project(~[Id: x|$x.id, 'Firm LegalName': x|$x.firm.legalName])->sort([ascending(~Id)])\n}\n", "join_conditions/join_conditions_person/the_same_condition_reads_the_same_from_the_other_end"), true, false);
    }
}
