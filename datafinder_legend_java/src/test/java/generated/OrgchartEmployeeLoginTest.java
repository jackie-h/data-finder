package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/employee_login: do not edit.
public class OrgchartEmployeeLoginTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_date() throws Exception {
        LegendHarness.assertRows("orgchart/expected/employee_login/a_navigation_is_filtered_by_a_date.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, manager: x|$x.manager->filter(e|$e.startDate == %2019-12-31).name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, manager])\n}\n", "orgchart/employee_login/a_navigation_is_filtered_by_a_date"), true, false);
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/employee_login/a_navigation_is_filtered_by_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, login: x|$x.logins->filter(e|$e.loggedInAt == %2024-02-29T10:00:00).id, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, login])\n}\n", "orgchart/employee_login/a_navigation_is_filtered_by_a_datetime"), true, false);
    }

    @Test
    public void t_an_employee_with_no_login_has_none_of_its_values() throws Exception {
        LegendHarness.assertRows("orgchart/expected/employee_login/an_employee_with_no_login_has_none_of_its_values.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Logins Logged In At': x|$x.logins.loggedInAt, _s0: x|$x.id])->sort([ascending(~_s0), ascending(~'Logins Logged In At')])->select(~[Name, 'Logins Logged In At'])\n}\n", "orgchart/employee_login/an_employee_with_no_login_has_none_of_its_values"), true, false);
    }

    @Test
    public void t_the_employees_who_have_logged_in() throws Exception {
        LegendHarness.assertRows("orgchart/expected/employee_login/the_employees_who_have_logged_in.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.logins->isNotEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/employee_login/the_employees_who_have_logged_in"), true, false);
    }

    @Test
    public void t_the_employees_who_have_never_logged_in() throws Exception {
        LegendHarness.assertRows("orgchart/expected/employee_login/the_employees_who_have_never_logged_in.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.logins->isEmpty())->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/employee_login/the_employees_who_have_never_logged_in"), true, false);
    }

    @Test
    public void t_the_employees_who_logged_in_during_february_2024() throws Exception {
        LegendHarness.assertRows("orgchart/expected/employee_login/the_employees_who_logged_in_during_february_2024.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.logins.loggedInAt->firstDayOfMonth() == %2024-02-01))->project(~[Name: x|$x.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name])\n}\n", "orgchart/employee_login/the_employees_who_logged_in_during_february_2024"), true, false);
    }
}
