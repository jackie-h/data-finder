package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_rate: do not edit.
public class SqlQueriesSqlQueriesRateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_date_after_every_range_ended_finds_only_the_open_one() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_a_query_with_the_columns_of_a_business_date_range_is_given_the_business_date() {}

    @Test
    @Ignore("the mapping reads a class from a query that is not one of the sets of a union")
    public void t_an_earlier_business_date_gets_the_earlier_rate_and_a_later_one_the_end_of_the_range() {}
}
