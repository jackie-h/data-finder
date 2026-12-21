package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_position: do not edit.
public class SqlQueriesSqlQueriesPositionTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_count_of_a_group_by_query_is_a_count_of_its_groups() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_count_of_a_group_by_query_with_a_filter_on_a_computed_column() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_filter_on_a_column_the_query_computes() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_group_by_query_gives_the_sum_of_each_group() {}
}
