package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_shout: do not edit.
public class SqlQueriesSqlQueriesShoutTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_query_that_reads_another_query() {}
}
