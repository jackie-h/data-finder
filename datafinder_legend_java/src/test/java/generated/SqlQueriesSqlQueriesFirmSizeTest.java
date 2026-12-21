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
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_count_of_a_column_and_a_count_of_its_distinct_values() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_filter_on_a_boolean_that_the_query_computes() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_filter_on_a_decimal_that_the_query_computes() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_query_over_a_query_in_its_from_that_counts_rows_and_has_literals() {}
}
