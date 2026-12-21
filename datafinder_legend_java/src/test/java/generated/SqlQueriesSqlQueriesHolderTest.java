package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_holder: do not edit.
public class SqlQueriesSqlQueriesHolderTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_join_to_a_milestoned_query_is_given_the_date_of_the_step() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_the_date_of_the_step_picks_the_version() {}
}
