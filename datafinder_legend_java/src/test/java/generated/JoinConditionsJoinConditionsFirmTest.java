package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/join_conditions/join_conditions_firm: do not edit.
public class JoinConditionsJoinConditionsFirmTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("join_conditions");
    }

    @Test
    public void t_a_filter_on_a_navigation_is_anded_with_the_condition_of_its_join() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_firm/a_filter_on_a_navigation_is_anded_with_the_condition_of_its_join.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->project(~[LegalName: x|$x.legalName, 'Employees FirstName': x|$x.employees->filter(each|($each.firstName == 'Mary')).firstName])->sort([ascending(~LegalName)])\n}\n", "join_conditions/join_conditions_firm/a_filter_on_a_navigation_is_anded_with_the_condition_of_its_join"), true, false);
    }

    @Test
    public void t_a_filter_on_a_property_reached_through_a_join_with_a_condition() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_firm/a_filter_on_a_property_reached_through_a_join_with_a_condition.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->filter(x|($x.employees.firstName == 'Bob'))->project(~[LegalName: x|$x.legalName])\n}\n", "join_conditions/join_conditions_firm/a_filter_on_a_property_reached_through_a_join_with_a_condition"), false, false);
    }

    @Test
    public void t_a_join_condition_of_is_null_and_is_not_null() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_firm/a_join_condition_of_is_null_and_is_not_null.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->project(~[LegalName: x|$x.legalName, 'Employees FirstName': x|$x.employees.firstName])->sort([ascending(~LegalName), ascending(~'Employees FirstName')])\n}\n", "join_conditions/join_conditions_firm/a_join_condition_of_is_null_and_is_not_null"), true, false);
    }
}
