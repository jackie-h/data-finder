package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/login_event_error: do not edit.
public class OrgchartLoginEventErrorTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_datetime_in_a_list_that_is_not_a_datetime() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|!($x.loggedInAt->in(['2024-01-15', 'tomorrow'])))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but 'tomorrow' is not");
    }

    @Test
    public void t_a_datetime_plus_an_hour_compared_with_text_that_is_not_a_datetime() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt->adjust(1, DurationUnit.HOURS) == 'tomorrow'))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but 'tomorrow' is not");
    }

    @Test
    public void t_a_datetime_with_an_hour_that_does_not_exist() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == '2024-01-15 24:00:00'))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text must be a day and a time that exist, but '2024-01-15 24:00:00' is not");
    }

    @Test
    public void t_a_datetime_with_seven_digits_of_fraction() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == '2024-01-15 10:30:00.1234567'))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but '2024-01-15 10:30:00.1234567' is not");
    }

    @Test
    public void t_a_datetime_without_seconds() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == '2024-01-15 10:30'))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text must be YYYY-MM-DD HH:MM:SS, such as 2024-01-15 10:30:00 (or just YYYY-MM-DD), but '2024-01-15 10:30' is not");
    }

    @Test
    public void t_a_datetime_written_with_a_time_zone() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt == '2024-01-15 10:30:00Z'))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text has no time zone, but '2024-01-15 10:30:00Z' has one");
    }

    @Test
    public void t_a_datetime_written_with_an_offset() throws Exception {
        LegendHarness.assertError("orgchart/models/orgchart_mapping_LoginEvent.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::LoginEvent.all()->filter(x|($x.loggedInAt > '2024-01-15T10:30:00+01:00'))->project(~[Id: x|$x.id])\n}\n", "value", "A datetime written as text has no time zone, but '2024-01-15T10:30:00+01:00' has one");
    }
}
