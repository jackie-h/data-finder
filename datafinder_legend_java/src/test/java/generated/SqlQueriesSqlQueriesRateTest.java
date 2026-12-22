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
    public void t_a_date_after_every_range_ended_finds_only_the_open_one() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_rate/a_date_after_every_range_ended_finds_only_the_open_one.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2023-01-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])\n}\n", "sql_queries/sql_queries_rate/a_date_after_every_range_ended_finds_only_the_open_one"), false, false);
    }

    @Test
    public void t_a_query_with_the_columns_of_a_business_date_range_is_given_the_business_date() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_rate/a_query_with_the_columns_of_a_business_date_range_is_given_the_business_date.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "sql_queries/sql_queries_rate/a_query_with_the_columns_of_a_business_date_range_is_given_the_business_date"), true, false);
    }

    @Test
    public void t_an_earlier_business_date_gets_the_earlier_rate_and_a_later_one_the_end_of_the_range() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_rate/an_earlier_business_date_gets_the_earlier_rate_and_a_later_one_the_end_of_the_range.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2020-07-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "sql_queries/sql_queries_rate/an_earlier_business_date_gets_the_earlier_rate_and_a_later_one_the_end_of_the_range"), true, false);
    }
}
