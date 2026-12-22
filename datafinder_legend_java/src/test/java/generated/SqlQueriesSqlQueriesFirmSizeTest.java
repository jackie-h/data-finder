package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_firm_size: do not edit.
public class SqlQueriesSqlQueriesFirmSizeTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_count_of_a_column_and_a_count_of_its_distinct_values() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm_size/a_count_of_a_column_and_a_count_of_its_distinct_values.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_FirmSize.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FirmSize.all()->project(~[Id: x|$x.id, Named: x|$x.named, DistinctNames: x|$x.distinctNames])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_firm_size/a_count_of_a_column_and_a_count_of_its_distinct_values"), true, false);
    }

    @Test
    public void t_a_filter_on_a_boolean_that_the_query_computes() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm_size/a_filter_on_a_boolean_that_the_query_computes.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_FirmSize.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FirmSize.all()->filter(x|($x.isLarge == true))->project(~[Id: x|$x.id])\n}\n", "sql_queries/sql_queries_firm_size/a_filter_on_a_boolean_that_the_query_computes"), false, false);
    }

    @Test
    public void t_a_filter_on_a_decimal_that_the_query_computes() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm_size/a_filter_on_a_decimal_that_the_query_computes.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_FirmSize.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FirmSize.all()->filter(x|($x.weight > 0.5D))->project(~[Id: x|$x.id])\n}\n", "sql_queries/sql_queries_firm_size/a_filter_on_a_decimal_that_the_query_computes"), false, false);
    }

    @Test
    public void t_a_query_over_a_query_in_its_from_that_counts_rows_and_has_literals() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm_size/a_query_over_a_query_in_its_from_that_counts_rows_and_has_literals.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_FirmSize.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FirmSize.all()->project(~[Id: x|$x.id, Headcount: x|$x.headcount, IsLarge: x|$x.isLarge, Weight: x|$x.weight])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_firm_size/a_query_over_a_query_in_its_from_that_counts_rows_and_has_literals"), true, false);
    }
}
