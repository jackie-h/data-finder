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
    public void t_a_date_before_any_row_of_the_table_on_the_way_finds_no_country() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_date_before_any_row_of_the_table_on_the_way_finds_no_country.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Citizenship Name': x|$x.citizenship->filter(e|$e.business_date == '1990-01-01').name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_date_before_any_row_of_the_table_on_the_way_finds_no_country"), true);
    }

    @Test
    public void t_a_date_given_to_a_property_of_the_embedded_address_reaches_the_table_on_the_way() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_date_given_to_a_property_of_the_embedded_address_reaches_the_table_on_the_way.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Home Country Name': x|$x.home.country->filter(e|$e.business_date == '2005-01-01').name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_date_given_to_a_property_of_the_embedded_address_reaches_the_table_on_the_way"), true);
    }

    @Test
    public void t_a_date_given_to_the_property_reaches_the_table_on_the_way() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_date_given_to_the_property_reaches_the_table_on_the_way.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Citizenship Name': x|$x.citizenship->filter(e|$e.business_date == '2005-01-01').name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_date_given_to_the_property_reaches_the_table_on_the_way"), true);
    }

    @Test
    public void t_a_filter_on_a_property_mapped_through_another_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_a_property_mapped_through_another_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.citizenship->filter(e|$e.business_date == '2024-01-01').name == 'United Kingdom'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_mapped_through_another_table"), true);
    }

    @Test
    public void t_a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.home.country->filter(e|$e.business_date == '2024-01-01').name == 'United States'))->project(~[Name: x|$x.name])\n}\n", "joins_through_tables/joins_through_tables_employee/a_filter_on_a_property_of_the_embedded_address_that_reaches_another_table"), false);
    }

    @Test
    public void t_a_property_mapped_through_another_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_property_mapped_through_another_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Citizenship Name': x|$x.citizenship->filter(e|$e.business_date == '2024-01-01').name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_property_mapped_through_another_table"), true);
    }

    @Test
    public void t_a_property_of_an_embedded_address_that_reaches_another_table() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/a_property_of_an_embedded_address_that_reaches_another_table.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Home Street': x|$x.home.street, 'Home Country Name': x|$x.home.country->filter(e|$e.business_date == '2024-01-01').name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/a_property_of_an_embedded_address_that_reaches_another_table"), true);
    }

    @Test
    public void t_the_country_of_the_home_and_of_citizenship_are_read_through_the_same_tables_separately() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/the_country_of_the_home_and_of_citizenship_are_read_through_the_same_tables_separately.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[Name: x|$x.name, 'Home Country Name': x|$x.home.country->filter(e|$e.business_date == '2024-01-01').name, 'Citizenship Name': x|$x.citizenship->filter(e|$e.business_date == '2024-01-01').name])->sort([ascending(~Name)])\n}\n", "joins_through_tables/joins_through_tables_employee/the_country_of_the_home_and_of_citizenship_are_read_through_the_same_tables_separately"), true);
    }

    @Test
    public void t_without_a_date_every_version_of_the_table_on_the_way_is_read() throws Exception {
        LegendHarness.assertRows("joins_through_tables/expected/joins_through_tables_employee/without_a_date_every_version_of_the_table_on_the_way_is_read.csv", LegendHarness.run("joins_through_tables/models/joins_through_tables_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->filter(x|($x.name == 'Linus'))->project(~[Name: x|$x.name, 'Citizenship Name': x|$x.citizenship.name])->sort([ascending(~'Citizenship Name')])\n}\n", "joins_through_tables/joins_through_tables_employee/without_a_date_every_version_of_the_table_on_the_way_is_read"), true);
    }
}
