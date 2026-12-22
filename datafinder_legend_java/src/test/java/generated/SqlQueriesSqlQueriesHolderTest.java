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
    public void t_a_join_to_a_milestoned_query_is_given_the_date_of_the_step() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_holder/a_join_to_a_milestoned_query_is_given_the_date_of_the_step.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Holder.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Holder.all()->project(~[Id: x|$x.id, 'Rate Amount': x|$x.rate(%2021-06-01).amount])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_holder/a_join_to_a_milestoned_query_is_given_the_date_of_the_step"), true, false);
    }

    @Test
    public void t_the_date_of_the_step_picks_the_version() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_holder/the_date_of_the_step_picks_the_version.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Holder.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Holder.all()->project(~[Id: x|$x.id, 'Rate Amount': x|$x.rate(%2020-07-01).amount])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_holder/the_date_of_the_step_picks_the_version"), true, false);
    }
}
