package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_keyless: do not edit.
public class OrgchartOrgchartKeylessTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_an_aggregate_of_an_aggregate_of_a_table_with_no_key_is_refused() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_keyless_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.employees.id->sum()])->aggregate(~['Sum Sum Employees Id': x|$x._0 : y|$y->sum()])\n}\n", "unsupported", "An aggregate of an aggregate is read for each row of a table with one primary key column");
    }

    @Test
    public void t_an_aggregate_of_the_reports_of_a_table_with_no_key_alone_covers_every_employee() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_alone_covers_every_employee.csv", LegendHarness.run("orgchart/models/orgchart_keyless_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[reports: x|$x.employees.id->count()])\n}\n", "orgchart/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_alone_covers_every_employee"), false, false);
    }

    @Test
    public void t_an_aggregate_of_the_reports_of_a_table_with_no_key_is_grouped_by_the_plain_columns() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_is_grouped_by_the_plain_columns.csv", LegendHarness.run("orgchart/models/orgchart_keyless_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, reports: x|$x.employees.id->count()])->sort([ascending(~Name)])\n}\n", "orgchart/orgchart_keyless/an_aggregate_of_the_reports_of_a_table_with_no_key_is_grouped_by_the_plain_columns"), true, false);
    }
}
