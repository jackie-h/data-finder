package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance_group_by/trade_group_by: do not edit.
public class FinanceGroupByTradeGroupByTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance_group_by");
    }

    @Test
    public void t_a_column_beside_an_aggregate_of_aggregates_is_grouped() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/a_column_beside_an_aggregate_of_aggregates_is_grouped.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~[Expression: x|$x._1 : y|($y->sum() / $y->count())])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/a_column_beside_an_aggregate_of_aggregates_is_grouped"), true);
    }

    @Test
    @Ignore("the query function extend")
    public void t_a_join_then_filter_group_and_order() {}

    @Test
    public void t_average_price_per_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/average_price_per_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Average Price': x|$x._1 : y|$y->average()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/average_price_per_account"), true);
    }

    @Test
    public void t_average_price_per_account_grouped_by_the_plain_columns() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/average_price_per_account_grouped_by_the_plain_columns.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Average Price': x|$x._1 : y|$y->average()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/average_price_per_account_grouped_by_the_plain_columns"), true);
    }

    @Test
    @Ignore("the column function is_true")
    public void t_average_price_settled_only() {}

    @Test
    @Ignore("the literal Agg(var='r', mapped='$r.price', fn='sum')")
    public void t_chain_aggregate_the_whole_relation() {}

    @Test
    @Ignore("the query function extend")
    public void t_chain_extend_an_expression_and_select() {}

    @Test
    @Ignore("the query function extend")
    public void t_chain_filter_on_a_boolean_column() {}

    @Test
    public void t_chain_filter_on_a_column() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_on_a_column.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 250.0))->sort([ascending(~price)])\n}\n", "finance_group_by/trade_group_by/chain_filter_on_a_column"), true);
    }

    @Test
    public void t_chain_filter_the_groups() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_the_groups.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->filter(r|($r.total > 400.0))->sort([descending(~total)])\n}\n", "finance_group_by/trade_group_by/chain_filter_the_groups"), true);
    }

    @Test
    public void t_chain_filter_the_groups_on_a_grouping_column() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_the_groups_on_a_grouping_column.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->filter(r|($r.account != 'Gamma Fund'))->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_filter_the_groups_on_a_grouping_column"), true);
    }

    @Test
    public void t_chain_filter_the_groups_on_a_grouping_column_and_a_total() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_the_groups_on_a_grouping_column_and_a_total.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->filter(r|($r.account != 'Gamma Fund'))->filter(r|($r.total > 400.0))->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_filter_the_groups_on_a_grouping_column_and_a_total"), true);
    }

    @Test
    @Ignore("the query function filter")
    public void t_chain_filter_with_two_conditions() {}

    @Test
    public void t_chain_group_by_a_column_and_aggregate() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_group_by_a_column_and_aggregate.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum(), trades: r|$r.price : y|$y->count()])->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_group_by_a_column_and_aggregate"), true);
    }

    @Test
    @Ignore("a group_by key that is not a column of the result")
    public void t_chain_group_by_an_expression_with_a_name() {}

    @Test
    @Ignore("a group_by key that is not a column of the result")
    public void t_chain_group_by_two_columns_in_one_step() {}

    @Test
    @Ignore("the keywords of join")
    public void t_chain_reads_joined_text_and_boolean_aggregates_by_their_types() {}

    @Test
    @Ignore("the query function extend")
    public void t_chain_window_over_all_rows() {}

    @Test
    @Ignore("the query function extend")
    public void t_chain_window_then_filter_on_it() {}

    @Test
    public void t_discrete_percentile_price_is_a_value_that_is_there() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/discrete_percentile_price_is_a_value_that_is_there.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.5, true, false)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/discrete_percentile_price_is_a_value_that_is_there"), true);
    }

    @Test
    @Ignore("the query function extend")
    public void t_exists_and_a_condition_on_the_row() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_and_not_exists_of_the_same_row() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_in_the_condition_of_an_exists() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_keeps_the_rows_that_have_a_match() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_of_a_bare_boolean_that_no_row_has() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_of_a_result_against_itself() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_or_a_condition_on_the_row() {}

    @Test
    @Ignore("the query function extend")
    public void t_exists_with_a_bare_boolean_in_its_condition() {}

    @Test
    public void t_group_count_per_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/group_count_per_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|1])->groupBy(~['Account Name'], ~[Count: x|$x._1 : y|$y->count()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/group_count_per_account"), true);
    }

    @Test
    public void t_having_a_pattern_on_an_optional_property_is_not_guarded() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/having_a_pattern_on_an_optional_property_is_not_guarded.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Branch City': x|$x.account.branch.city, _1: x|$x.price])->groupBy(~['Account Branch City'], ~[total: x|$x._1 : y|$y->sum()])->filter(x|$x.'Account Branch City'->startsWith('Lon'))\n}\n", "finance_group_by/trade_group_by/having_a_pattern_on_an_optional_property_is_not_guarded"), false);
    }

    @Test
    @Ignore("the query function extend")
    public void t_join_full_keeps_the_rows_of_both_that_find_no_match() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_inner_on_a_column_of_each() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_left_keeps_the_rows_that_find_no_match() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_of_a_join_then_a_filter_on_the_right_side() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_on_a_bare_boolean() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_on_comparisons_combined_with_and_and_or() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_on_two_comparisons_one_of_them_not_equal() {}

    @Test
    @Ignore("the query function extend")
    public void t_join_right_keeps_every_row_of_the_right() {}

    @Test
    public void t_median_price_of_all_the_trades() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/median_price_of_all_the_trades.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|$x.price, _1: x|$x.price])->aggregate(~[median: x|$x._0 : y|$y->percentile(0.5, true, true), p90: x|$x._1 : y|$y->percentile(0.9, true, false)])\n}\n", "finance_group_by/trade_group_by/median_price_of_all_the_trades"), false);
    }

    @Test
    public void t_median_price_per_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/median_price_per_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.5, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/median_price_per_account"), true);
    }

    @Test
    @Ignore("the query function extend")
    public void t_not_exists_keeps_the_rows_that_have_none() {}

    @Test
    @Ignore("the column function percentile")
    public void t_percentile_of_an_expression() {}

    @Test
    public void t_percentile_price_from_the_largest_value() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/percentile_price_from_the_largest_value.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.25, false, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/percentile_price_from_the_largest_value"), true);
    }

    @Test
    public void t_percentile_price_interpolates_between_the_values() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/percentile_price_interpolates_between_the_values.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.25, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/percentile_price_interpolates_between_the_values"), true);
    }

    @Test
    public void t_quantile_price_by_inverted_cdf_is_a_value_that_is_there() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/quantile_price_by_inverted_cdf_is_a_value_that_is_there.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Quantile Price': x|$x._1 : y|$y->percentile(0.9, true, false)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/quantile_price_by_inverted_cdf_is_a_value_that_is_there"), true);
    }

    @Test
    public void t_quantile_price_is_the_percentile_as_numpy_names_it() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/quantile_price_is_the_percentile_as_numpy_names_it.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Quantile Price': x|$x._1 : y|$y->percentile(0.9, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/quantile_price_is_the_percentile_as_numpy_names_it"), true);
    }

    @Test
    @Ignore("the query function extend")
    public void t_when_of_a_bare_boolean() {}

    @Test
    @Ignore("the query function extend")
    public void t_when_of_an_exists() {}
}
