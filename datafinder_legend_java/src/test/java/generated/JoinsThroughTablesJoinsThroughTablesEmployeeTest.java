package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/joins_through_tables/joins_through_tables_employee: do not edit.
public class JoinsThroughTablesJoinsThroughTablesEmployeeTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("joins_through_tables");
    }

    @Test
    public void t_a_date_before_every_citizenship_reads_no_country() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_date_before_every_citizenship_reads_no_country.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Citizenships Country Name': x|$x.citizenships(%1980-01-01).country.name])->sort([ascending(~Name), ascending(~'Citizenships Country Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/a_date_before_every_citizenship_reads_no_country"), true, false);
    }

    @Test
    public void t_a_filter_on_a_property_mapped_through_a_link_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_a_property_mapped_through_a_link_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.projects.name == 'Atlas'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_mapped_through_a_link_table"), true, false);
    }

    @Test
    public void t_a_filter_on_a_property_mapped_through_three_tables() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_a_property_mapped_through_three_tables.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.site.name == 'London'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_mapped_through_three_tables"), true, false);
    }

    @Test
    public void t_a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.home.country.name == 'United States'))->project(~[Name: x|$x.name])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table"), false, false);
    }

    @Test
    public void t_a_filter_on_the_country_of_a_citizenship_held_on_a_date() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_the_country_of_a_citizenship_held_on_a_date.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.citizenships(%2024-01-01).country.name == 'Sweden'))->project(~[Name: x|$x.name])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_the_country_of_a_citizenship_held_on_a_date"), false, false);
    }

    @Test
    public void t_a_filter_on_the_country_of_a_citizenship_held_on_an_earlier_date() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_the_country_of_a_citizenship_held_on_an_earlier_date.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.citizenships(%2005-06-01).country.name == 'Finland'))->project(~[Name: x|$x.name])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_the_country_of_a_citizenship_held_on_an_earlier_date"), false, false);
    }

    @Test
    public void t_a_filter_on_the_country_of_the_embedded_address_matches_each_employee_with_it() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_the_country_of_the_embedded_address_matches_each_employee_with_it.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.home.country.name == 'United Kingdom'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_the_country_of_the_embedded_address_matches_each_employee_with_it"), true, false);
    }

    @Test
    public void t_a_property_mapped_through_a_link_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_property_mapped_through_a_link_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Projects Name': x|$x.projects.name])->sort([ascending(~Name), ascending(~'Projects Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/a_property_mapped_through_a_link_table"), true, false);
    }

    @Test
    public void t_a_property_mapped_through_three_tables() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_property_mapped_through_three_tables.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Site Name': x|$x.site.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_property_mapped_through_three_tables"), true, false);
    }

    @Test
    public void t_a_property_of_an_embedded_address_that_reaches_another_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_property_of_an_embedded_address_that_reaches_another_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Home Street': x|$x.home.street, 'Home Country Name': x|$x.home.country.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_property_of_an_embedded_address_that_reaches_another_table"), true, false);
    }

    @Test
    public void t_an_earlier_date_reads_the_earlier_citizenships() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/an_earlier_date_reads_the_earlier_citizenships.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Citizenships Country Name': x|$x.citizenships(%2005-06-01).country.name])->sort([ascending(~Name), ascending(~'Citizenships Country Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/an_earlier_date_reads_the_earlier_citizenships"), true, false);
    }

    @Test
    public void t_an_employee_with_a_project_exists_once_however_many_projects() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/an_employee_with_a_project_exists_once_however_many_projects.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.projects->isNotEmpty())->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/an_employee_with_a_project_exists_once_however_many_projects"), true, false);
    }

    @Test
    public void t_an_employee_with_a_project_of_a_name_exists() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/an_employee_with_a_project_of_a_name_exists.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.projects->filter(e|$e.name == 'Atlas')->isNotEmpty())->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/an_employee_with_a_project_of_a_name_exists"), true, false);
    }

    @Test
    public void t_an_employee_with_no_project_does_not_exist() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/an_employee_with_no_project_does_not_exist.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|$x.projects->isEmpty())->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/an_employee_with_no_project_does_not_exist"), true, false);
    }

    @Test
    public void t_the_countries_of_the_citizenships_held_on_a_date() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/the_countries_of_the_citizenships_held_on_a_date.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Citizenships Country Name': x|$x.citizenships(%2024-01-01).country.name])->sort([ascending(~Name), ascending(~'Citizenships Country Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/the_countries_of_the_citizenships_held_on_a_date"), true, false);
    }

    @Test
    public void t_the_end_date_of_a_citizenship_is_not_in_its_range() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/the_end_date_of_a_citizenship_is_not_in_its_range.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Linus'))->project(~[Name: x|$x.name, 'Citizenships Country Name': x|$x.citizenships(%2010-01-01).country.name])->sort([ascending(~Name), ascending(~'Citizenships Country Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/the_end_date_of_a_citizenship_is_not_in_its_range"), true, false);
    }

    @Test
    public void t_the_paths_of_each_kind_are_read_together() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/the_paths_of_each_kind_are_read_together.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Home Country Name': x|$x.home.country.name, 'Projects Name': x|$x.projects.name, 'Site Name': x|$x.site.name])->sort([ascending(~Name), ascending(~'Projects Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/the_paths_of_each_kind_are_read_together"), true, false);
    }

    @Test
    public void t_the_start_date_of_a_citizenship_is_in_its_range() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/the_start_date_of_a_citizenship_is_in_its_range.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Marie'))->project(~[Name: x|$x.name, 'Citizenships Country Name': x|$x.citizenships(%2015-01-01).country.name])->sort([ascending(~Name), ascending(~'Citizenships Country Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/the_start_date_of_a_citizenship_is_in_its_range"), true, false);
    }

    @Test
    public void t_without_a_date_every_citizenship_is_read() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/without_a_date_every_citizenship_is_read.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Linus'))->project(~[Name: x|$x.name, 'Citizenships Country Name': x|$x.citizenships.country.name])->sort([ascending(~Name), ascending(~'Citizenships Country Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/without_a_date_every_citizenship_is_read"), true, false);
    }
}
