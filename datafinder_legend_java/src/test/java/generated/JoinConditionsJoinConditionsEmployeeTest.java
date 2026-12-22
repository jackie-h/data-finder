package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/join_conditions/join_conditions_employee: do not edit.
public class JoinConditionsJoinConditionsEmployeeTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("join_conditions");
    }

    @Test
    public void t_a_condition_on_a_table_joined_to_itself_says_which_side_each_column_is_on() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_employee/a_condition_on_a_table_joined_to_itself_says_which_side_each_column_is_on.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, 'Manager Name': x|$x.manager.name])->sort([ascending(~Id)])\n}\n", "join_conditions/join_conditions_employee/a_condition_on_a_table_joined_to_itself_says_which_side_each_column_is_on"), true, false);
    }

    @Test
    public void t_the_join_followed_from_the_other_end_swaps_the_sides() throws Exception {
        LegendHarness.assertRows("join_conditions/expected/join_conditions_employee/the_join_followed_from_the_other_end_swaps_the_sides.csv", LegendHarness.run("join_conditions/models/join_conditions_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Id: x|$x.id, 'Reports Name': x|$x.reports.name])->sort([ascending(~Id), ascending(~'Reports Name')])\n}\n", "join_conditions/join_conditions_employee/the_join_followed_from_the_other_end_swaps_the_sides"), true, false);
    }
}
