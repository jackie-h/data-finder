package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_tag: do not edit.
public class SqlQueriesSqlQueriesTagTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_filter_on_the_expression() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_tag/a_filter_on_the_expression.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Tag.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Tag.all()->filter(x|($x.text == 'Mr Ann'))->project(~[Id: x|$x.id])\n}\n", "sql_queries/sql_queries_tag/a_filter_on_the_expression"), false, false);
    }

    @Test
    public void t_a_property_that_is_an_expression_of_the_querys_columns() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_tag/a_property_that_is_an_expression_of_the_querys_columns.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Tag.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Tag.all()->project(~[Id: x|$x.id, Text: x|$x.text])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_tag/a_property_that_is_an_expression_of_the_querys_columns"), true, false);
    }

    @Test
    public void t_properties_that_are_a_negative_literal_a_concat_a_trim_and_a_case_of_or_and_not_in() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_tag/properties_that_are_a_negative_literal_a_concat_a_trim_and_a_case_of_or_and_not_in.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Tag.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Tag.all()->project(~[Id: x|$x.id, AgeLessFive: x|$x.ageLessFive, Pair: x|$x.pair, Trimmed: x|$x.trimmed, Band: x|$x.band])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_tag/properties_that_are_a_negative_literal_a_concat_a_trim_and_a_case_of_or_and_not_in"), true, false);
    }
}
