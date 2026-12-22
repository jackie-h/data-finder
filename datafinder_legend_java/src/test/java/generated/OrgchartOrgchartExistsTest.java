package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_exists: do not edit.
public class OrgchartOrgchartExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_exists_and_not_exists_on_one_step_cover_every_row_once() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/exists_and_not_exists_on_one_step_cover_every_row_once.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.employees->isNotEmpty() || $x.employees->isEmpty()))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/exists_and_not_exists_on_one_step_cover_every_row_once"), true, false);
    }

    @Test
    public void t_exists_or_a_comparison_under_an_and() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/exists_or_a_comparison_under_an_and.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|(($x.manager->isNotEmpty() || ($x.id == 1)) && ($x.id < 4)))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/exists_or_a_comparison_under_an_and"), true, false);
    }

    @Test
    public void t_exists_to_many_counts_a_row_once() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/exists_to_many_counts_a_row_once.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.employees->isNotEmpty())->project(~[_0: x|1])->aggregate(~[Count: x|$x._0 : y|$y->count()])\n}\n", "orgchart/orgchart_exists/exists_to_many_counts_a_row_once"), false, false);
    }

    @Test
    public void t_exists_to_many_is_one_row_however_many_rows_match() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/exists_to_many_is_one_row_however_many_rows_match.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.employees->isNotEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/exists_to_many_is_one_row_however_many_rows_match"), true, false);
    }

    @Test
    public void t_exists_to_many_through_a_to_one_step_is_one_row() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/exists_to_many_through_a_to_one_step_is_one_row.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.manager.employees->isNotEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/exists_to_many_through_a_to_one_step_is_one_row"), true, false);
    }

    @Test
    public void t_exists_to_one_is_a_row_with_a_manager() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/exists_to_one_is_a_row_with_a_manager.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.manager->isNotEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/exists_to_one_is_a_row_with_a_manager"), true, false);
    }

    @Test
    public void t_not_exists_or_a_comparison() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/not_exists_or_a_comparison.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.manager->isEmpty() || ($x.id == 4)))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/not_exists_or_a_comparison"), true, false);
    }

    @Test
    public void t_not_exists_to_many_is_a_row_with_no_match() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/not_exists_to_many_is_a_row_with_no_match.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.employees->isEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/not_exists_to_many_is_a_row_with_no_match"), true, false);
    }

    @Test
    public void t_not_exists_to_one_includes_a_missing_key() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/not_exists_to_one_includes_a_missing_key.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.manager->isEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/orgchart_exists/not_exists_to_one_includes_a_missing_key"), true, false);
    }

    @Test
    public void t_reading_a_value_through_the_step_keeps_a_row_for_each_match() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.employees->isNotEmpty())->project(~[Name: x|$x.name, 'Employees Name': x|$x.employees.name, _s0: x|$x.id])->sort([ascending(~_s0), ascending(~'Employees Name')])->select(~[Name, 'Employees Name'])\n}\n", "orgchart/orgchart_exists/reading_a_value_through_the_step_keeps_a_row_for_each_match"), true, false);
    }
}
