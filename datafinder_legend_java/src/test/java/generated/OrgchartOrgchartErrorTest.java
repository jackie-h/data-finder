package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_error: do not edit.
public class OrgchartOrgchartErrorTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_date_column_compared_with_a_datetime_written_as_text() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == '2024-01-15 10:30:00'))->project(~[Id: x|$x.id])\n}\n", "value", "A date has no time: give a date as YYYY-MM-DD, but '2024-01-15 10:30:00' has one");
    }

    @Test
    public void t_a_date_column_compared_with_text_that_is_not_a_date() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate != 'yesterday'))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but 'yesterday' is not");
    }

    @Test
    public void t_a_date_in_a_list_written_day_first() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.startDate->in(['2024-01-15', '15/01/2024']))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '15/01/2024' is not");
    }

    @Test
    public void t_a_date_plus_a_day_compared_with_a_datetime_written_as_text() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->adjust(1, DurationUnit.DAYS) == '2020-01-01 10:00:00'))->project(~[Id: x|$x.id])\n}\n", "value", "A date has no time: give a date as YYYY-MM-DD, but '2020-01-01 10:00:00' has one");
    }

    @Test
    public void t_a_date_without_dashes() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate > '20240115'))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '20240115' is not");
    }

    @Test
    public void t_a_date_without_zero_padding() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == '2024-1-5'))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '2024-1-5' is not");
    }

    @Test
    public void t_a_date_written_day_first() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == '15/01/2024'))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '15/01/2024' is not");
    }

    @Test
    public void t_a_day_that_does_not_exist() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate == '2023-02-29'))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be a day that exists, but '2023-02-29' is not");
    }

    @Test
    public void t_the_first_day_of_the_month_compared_with_a_date_written_day_first() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.startDate->firstDayOfMonth() == '01/03/2021'))->project(~[Id: x|$x.id])\n}\n", "value", "A date written as text must be YYYY-MM-DD, such as 2024-01-15, but '01/03/2021' is not");
    }
}
