package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_query_sets/sql_query_sets_application: do not edit.
public class SqlQuerySetsSqlQuerySetsApplicationTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_query_sets");
    }

    @Test
    public void t_a_constant_of_a_set_is_a_column_of_its_query() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_application/a_constant_of_a_set_is_a_column_of_its_query.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_embedded_mapping_Application.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Application.all()->project(~[Id: x|$x.id, 'Firm LegalName': x|$x.firm.legalName])->sort([ascending(~Id), ascending(~'Firm LegalName')])\n}\n", "sql_query_sets/sql_query_sets_application/a_constant_of_a_set_is_a_column_of_its_query"), true, false);
    }

    @Test
    public void t_a_filter_on_an_embedded_property_of_the_union() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_application/a_filter_on_an_embedded_property_of_the_union.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_embedded_mapping_Application.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Application.all()->filter(x|($x.applicant.address.name == '1 High St'))->project(~[Id: x|$x.id, 'Applicant FirstName': x|$x.applicant.firstName])\n}\n", "sql_query_sets/sql_query_sets_application/a_filter_on_an_embedded_property_of_the_union"), false, false);
    }

    @Test
    public void t_an_embedded_object_is_read_from_the_columns_of_the_set_a_row_is_of() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_application/an_embedded_object_is_read_from_the_columns_of_the_set_a_row_is_of.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_embedded_mapping_Application.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Application.all()->project(~[Id: x|$x.id, Source: x|$x.source, 'Applicant FirstName': x|$x.applicant.firstName, 'Applicant NickName': x|$x.applicant.nickName])->sort([ascending(~Id), ascending(~Source)])\n}\n", "sql_query_sets/sql_query_sets_application/an_embedded_object_is_read_from_the_columns_of_the_set_a_row_is_of"), true, false);
    }

    @Test
    public void t_an_object_embedded_in_an_embedded_object() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_application/an_object_embedded_in_an_embedded_object.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_embedded_mapping_Application.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Application.all()->project(~[Id: x|$x.id, 'Applicant Address Name': x|$x.applicant.address.name])->sort([ascending(~Id), ascending(~'Applicant Address Name')])\n}\n", "sql_query_sets/sql_query_sets_application/an_object_embedded_in_an_embedded_object"), true, false);
    }
}
