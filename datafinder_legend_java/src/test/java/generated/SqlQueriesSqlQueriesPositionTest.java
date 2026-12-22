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
    public void t_a_count_of_a_group_by_query_is_a_count_of_its_groups() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_position/a_count_of_a_group_by_query_is_a_count_of_its_groups.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Position.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Position.all()->project(~[_0: x|1])->aggregate(~[n: x|$x._0 : y|$y->count()])\n}\n", "sql_queries/sql_queries_position/a_count_of_a_group_by_query_is_a_count_of_its_groups"), false, false);
    }

    @Test
    public void t_a_count_of_a_group_by_query_with_a_filter_on_a_computed_column() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_position/a_count_of_a_group_by_query_with_a_filter_on_a_computed_column.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Position.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Position.all()->filter(x|($x.quantity > 5))->project(~[_0: x|1])->aggregate(~[n: x|$x._0 : y|$y->count()])\n}\n", "sql_queries/sql_queries_position/a_count_of_a_group_by_query_with_a_filter_on_a_computed_column"), false, false);
    }

    @Test
    public void t_a_filter_on_a_column_the_query_computes() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_position/a_filter_on_a_column_the_query_computes.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Position.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Position.all()->filter(x|($x.quantity > 5))->project(~[Gsn: x|$x.gsn])\n}\n", "sql_queries/sql_queries_position/a_filter_on_a_column_the_query_computes"), false, false);
    }

    @Test
    public void t_a_group_by_query_gives_the_sum_of_each_group() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_position/a_group_by_query_gives_the_sum_of_each_group.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Position.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Position.all()->project(~[Gsn: x|$x.gsn, Quantity: x|$x.quantity])->sort([ascending(~Gsn)])\n}\n", "sql_queries/sql_queries_position/a_group_by_query_gives_the_sum_of_each_group"), true, false);
    }
}
