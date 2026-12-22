package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_quote: do not edit.
public class SqlQueriesSqlQueriesQuoteTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_query_with_a_processing_and_a_business_range_is_given_both_dates() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_quote/a_query_with_a_processing_and_a_business_range_is_given_both_dates.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "sql_queries/sql_queries_quote/a_query_with_a_processing_and_a_business_range_is_given_both_dates"), true, false);
    }

    @Test
    public void t_an_earlier_processing_time_gets_the_version_known_then() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_quote/an_earlier_processing_time_gets_the_version_known_then.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2020-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "sql_queries/sql_queries_quote/an_earlier_processing_time_gets_the_version_known_then"), true, false);
    }
}
