package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_firm: do not edit.
public class SqlQueriesSqlQueriesFirmTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_count_of_a_query_by_each_firm_is_one() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_count_of_a_query_is_a_count_of_its_rows() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_distinct_query_gives_each_firm_once() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_join_from_a_query_back_to_the_table_it_reads() {}
}
