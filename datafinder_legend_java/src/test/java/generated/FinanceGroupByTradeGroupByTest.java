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
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/a_column_beside_an_aggregate_of_aggregates_is_grouped.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~[Expression: x|$x._1 : y|($y->sum() / $y->count())])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/a_column_beside_an_aggregate_of_aggregates_is_grouped"), true, false);
    }

    @Test
    public void t_a_join_then_filter_group_and_order() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/a_join_then_filter_group_and_order.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[total_account: x|$x.account.name, n: x|$x.symbol, spent: x|$x.price])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[total_account: x|$x.account.name, n: x|$x.symbol, spent: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total]), JoinKind.INNER, {t, a|($t.account == $a.total_account)})->filter(r|($r.price > 150.0))->groupBy(~[total_account], ~[n: r|$r.price : y|$y->count(), spent: r|$r.price : y|$y->sum()])->sort([descending(~spent)])\n}\n", "finance_group_by/trade_group_by/a_join_then_filter_group_and_order"), true, false);
    }

    @Test
    public void t_average_price_per_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/average_price_per_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Average Price': x|$x._1 : y|$y->average()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/average_price_per_account"), true, false);
    }

    @Test
    public void t_average_price_per_account_grouped_by_the_plain_columns() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/average_price_per_account_grouped_by_the_plain_columns.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Average Price': x|$x._1 : y|$y->average()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/average_price_per_account_grouped_by_the_plain_columns"), true, false);
    }

    @Test
    public void t_average_price_settled_only() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/average_price_settled_only.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.isSettled == true))->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Average Price': x|$x._1 : y|$y->average()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/average_price_settled_only"), true, false);
    }

    @Test
    public void t_chain_aggregate_the_whole_relation() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_aggregate_the_whole_relation.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[total: x|$x.account.name, highest: x|$x.symbol, average_of_five: x|$x.price])->aggregate(~[total: r|$r.price : y|$y->sum(), highest: r|$r.price : y|$y->max(), average_of_five: r|$r.price : y|($y->sum() / 5.0)])\n}\n", "finance_group_by/trade_group_by/chain_aggregate_the_whole_relation"), false, false);
    }

    @Test
    public void t_chain_extend_an_expression_and_select() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_extend_an_expression_and_select.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->extend(~[double: r|($r.price * 2.0)])->select(~[sym, double])->sort([descending(~double)])->limit(2)\n}\n", "finance_group_by/trade_group_by/chain_extend_an_expression_and_select"), true, false);
    }

    @Test
    public void t_chain_filter_on_a_boolean_column() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_on_a_boolean_column.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->extend(~[expensive: r|($r.price > 250.0)])->filter(r|$r.expensive)->select(~[account, sym, price])->sort([ascending(~price)])\n}\n", "finance_group_by/trade_group_by/chain_filter_on_a_boolean_column"), true, false);
    }

    @Test
    public void t_chain_filter_on_a_column() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_on_a_column.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 250.0))->sort([ascending(~price)])\n}\n", "finance_group_by/trade_group_by/chain_filter_on_a_column"), true, false);
    }

    @Test
    public void t_chain_filter_the_groups() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_the_groups.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->filter(r|($r.total > 400.0))->sort([descending(~total)])\n}\n", "finance_group_by/trade_group_by/chain_filter_the_groups"), true, false);
    }

    @Test
    public void t_chain_filter_the_groups_on_a_grouping_column() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_the_groups_on_a_grouping_column.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->filter(r|($r.account != 'Gamma Fund'))->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_filter_the_groups_on_a_grouping_column"), true, false);
    }

    @Test
    public void t_chain_filter_the_groups_on_a_grouping_column_and_a_total() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_the_groups_on_a_grouping_column_and_a_total.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->filter(r|($r.account != 'Gamma Fund'))->filter(r|($r.total > 400.0))->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_filter_the_groups_on_a_grouping_column_and_a_total"), true, false);
    }

    @Test
    public void t_chain_filter_with_two_conditions() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_filter_with_two_conditions.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|(($r.price > 150.0)) && (($r.price < 450.0)))->sort([ascending(~price)])\n}\n", "finance_group_by/trade_group_by/chain_filter_with_two_conditions"), true, false);
    }

    @Test
    public void t_chain_group_by_a_column_and_aggregate() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_group_by_a_column_and_aggregate.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, total: x|$x.symbol, trades: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum(), trades: r|$r.price : y|$y->count()])->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_group_by_a_column_and_aggregate"), true, false);
    }

    @Test
    public void t_chain_group_by_an_expression_with_a_name() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_group_by_an_expression_with_a_name.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[size: x|$x.account.name, n: x|$x.symbol, total: x|$x.price])->groupBy(~[size], ~[n: r|$r.price : y|$y->count(), total: r|$r.price : y|$y->sum()])->sort([ascending(~size)])\n}\n", "finance_group_by/trade_group_by/chain_group_by_an_expression_with_a_name"), true, false);
    }

    @Test
    public void t_chain_group_by_two_columns_in_one_step() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_group_by_two_columns_in_one_step.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[flag_account: x|$x.account.name, flag_sym: x|$x.symbol, flag_price: x|$x.price, settled: x|$x.isSettled])->groupBy(~[flag_account, settled], ~[total: r|$r.flag_price : y|$y->sum()])->sort([ascending(~flag_account), ascending(~settled)])\n}\n", "finance_group_by/trade_group_by/chain_group_by_two_columns_in_one_step"), true, false);
    }

    @Test
    public void t_chain_reads_joined_text_and_boolean_aggregates_by_their_types() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_reads_joined_text_and_boolean_aggregates_by_their_types.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[symbols: r|$r.sym : y|$y->sort()->joinStrings(','), all_dear: r|($r.price > 250.0) : y|$y, any_dear: r|($r.price > 250.0) : y|$y, trades: r|$r.price : y|$y->count(), different_symbols: r|$r.sym : y|$y->distinct()->count(), average: r|$r.price : y|$y->average()])->sort([ascending(~account)])->limit(3)->filter(r|($r.symbols != 'MSFT,TSLA'))->extend(~[shown: r|if($r.symbols->isEmpty(), |'none', |$r.symbols)])->select(~[account, shown, all_dear, any_dear, trades, different_symbols, average])->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_reads_joined_text_and_boolean_aggregates_by_their_types"), true, false);
    }

    @Test
    public void t_chain_window_over_all_rows() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_window_over_all_rows.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->extend(~top: {p, w, r|$r.price} : y|$y->max())->filter(r|($r.price == $r.top))->select(~[account, sym, price])\n}\n", "finance_group_by/trade_group_by/chain_window_over_all_rows"), false, false);
    }

    @Test
    public void t_chain_window_then_filter_on_it() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/chain_window_then_filter_on_it.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->extend(over(~[account]), ~top: {p, w, r|$r.price} : y|$y->max())->filter(r|($r.price == $r.top))->select(~[account, sym, price])->sort([ascending(~account)])\n}\n", "finance_group_by/trade_group_by/chain_window_then_filter_on_it"), true, false);
    }

    @Test
    public void t_discrete_percentile_price_is_a_value_that_is_there() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/discrete_percentile_price_is_a_value_that_is_there.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.5, true, false)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/discrete_percentile_price_is_a_value_that_is_there"), true, false);
    }

    @Test
    public void t_exists_and_a_condition_on_the_row() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_and_a_condition_on_the_row.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account, total])->filter(r|(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account)) && ($r.total > 600.0)))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_and_a_condition_on_the_row"), true, false);
    }

    @Test
    public void t_exists_and_not_exists_of_the_same_row() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_and_not_exists_of_the_same_row.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account)) && !(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 450.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account)))))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_and_not_exists_of_the_same_row"), true, false);
    }

    @Test
    public void t_exists_in_the_condition_of_an_exists() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_in_the_condition_of_an_exists.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|(($t.dear_account == $r.total_account) && spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 450.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(u|($u.dear_sym == $t.dear_sym)))))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_in_the_condition_of_an_exists"), true, false);
    }

    @Test
    public void t_exists_keeps_the_rows_that_have_a_match() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_keeps_the_rows_that_have_a_match.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account)))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_keeps_the_rows_that_have_a_match"), true, false);
    }

    @Test
    public void t_exists_of_a_bare_boolean_that_no_row_has() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_of_a_bare_boolean_that_no_row_has.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|spec::Trade.all(%2030-01-01T00:00:00)->project(~[flag_account: x|$x.account.name, flag_sym: x|$x.symbol, flag_price: x|$x.price, settled: x|$x.isSettled])->filter(r|(($r.flag_price > 350.0) && ($r.flag_price < 450.0)))->exists(s|$s.settled))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_of_a_bare_boolean_that_no_row_has"), true, false);
    }

    @Test
    public void t_exists_of_a_result_against_itself() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_of_a_result_against_itself.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->filter(r|spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->exists(s|($s.total > $r.total)))->select(~[total_account, total])->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_of_a_result_against_itself"), true, false);
    }

    @Test
    public void t_exists_or_a_condition_on_the_row() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_or_a_condition_on_the_row.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 450.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account)) || ($r.total_account == 'Alpha Fund')))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_or_a_condition_on_the_row"), true, false);
    }

    @Test
    public void t_exists_with_a_bare_boolean_in_its_condition() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/exists_with_a_bare_boolean_in_its_condition.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|spec::Trade.all(%2030-01-01T00:00:00)->project(~[flag_account: x|$x.account.name, flag_sym: x|$x.symbol, flag_price: x|$x.price, settled: x|$x.isSettled])->exists(s|((($s.flag_account == $r.total_account) && $s.settled) && ($s.flag_price > 350.0))))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/exists_with_a_bare_boolean_in_its_condition"), true, false);
    }

    @Test
    public void t_group_count_per_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/group_count_per_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|1])->groupBy(~['Account Name'], ~[Count: x|$x._1 : y|$y->count()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/group_count_per_account"), true, false);
    }

    @Test
    public void t_having_a_pattern_on_an_optional_property_is_not_guarded() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/having_a_pattern_on_an_optional_property_is_not_guarded.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Branch City': x|$x.account.branch.city, _1: x|$x.price])->groupBy(~['Account Branch City'], ~[total: x|$x._1 : y|$y->sum()])->filter(x|$x.'Account Branch City'->startsWith('Lon'))\n}\n", "finance_group_by/trade_group_by/having_a_pattern_on_an_optional_property_is_not_guarded"), false, false);
    }

    @Test
    public void t_join_full_keeps_the_rows_of_both_that_find_no_match() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_full_keeps_the_rows_of_both_that_find_no_match.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->filter(r|($r.total_account != 'Gamma Fund'))->select(~[total_account])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym]), JoinKind.FULL, {a, t|($a.total_account == $t.dear_account)})->select(~[total_account, dear_sym])->sort([ascending(~total_account), ascending(~dear_sym)])\n}\n", "finance_group_by/trade_group_by/join_full_keeps_the_rows_of_both_that_find_no_match"), true, false);
    }

    @Test
    public void t_join_inner_on_a_column_of_each() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_inner_on_a_column_of_each.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[sym: x|$x.account.name, price: x|$x.symbol, total: x|$x.price])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[sym: x|$x.account.name, price: x|$x.symbol, total: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total]), JoinKind.INNER, {t, a|($t.account == $a.total_account)})->select(~[sym, price, total])->sort([ascending(~price)])\n}\n", "finance_group_by/trade_group_by/join_inner_on_a_column_of_each"), true, false);
    }

    @Test
    public void t_join_left_keeps_the_rows_that_find_no_match() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_left_keeps_the_rows_that_find_no_match.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym]), JoinKind.LEFT, {a, t|($a.total_account == $t.dear_account)})->select(~[total_account, dear_sym])->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/join_left_keeps_the_rows_that_find_no_match"), true, false);
    }

    @Test
    public void t_join_of_a_join_then_a_filter_on_the_right_side() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_of_a_join_then_a_filter_on_the_right_side.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[total_account: x|$x.account.name, dear_sym: x|$x.symbol, flag_sym: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[total_account: x|$x.account.name, dear_sym: x|$x.symbol, flag_sym: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym]), JoinKind.LEFT, {a, t|($a.total_account == $t.dear_account)})->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[flag_account: x|$x.account.name, flag_sym: x|$x.symbol, flag_price: x|$x.price, settled: x|$x.isSettled]), JoinKind.INNER, {r, t|($r.total_account == $t.flag_account)})->filter(r|$r.dear_sym->isNotEmpty())->select(~[total_account, dear_sym, flag_sym])->sort([ascending(~total_account), ascending(~flag_sym)])\n}\n", "finance_group_by/trade_group_by/join_of_a_join_then_a_filter_on_the_right_side"), true, false);
    }

    @Test
    public void t_join_on_a_bare_boolean() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_on_a_bare_boolean.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[flag_account: x|$x.account.name, flag_sym: x|$x.symbol, flag_price: x|$x.price, settled: x|$x.isSettled])->filter(r|($r.flag_price > 350.0)), JoinKind.INNER, {a, t|$t.settled})->select(~[total_account, flag_sym])->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/join_on_a_bare_boolean"), true, false);
    }

    @Test
    public void t_join_on_comparisons_combined_with_and_and_or() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_on_comparisons_combined_with_and_and_or.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price]), JoinKind.INNER, {a, t|((($a.total_account == $t.account) && ($a.total != $t.price)) || ($t.price > 450.0))})->select(~[total_account, sym])->sort([ascending(~total_account), ascending(~sym)])\n}\n", "finance_group_by/trade_group_by/join_on_comparisons_combined_with_and_and_or"), true, false);
    }

    @Test
    public void t_join_on_two_comparisons_one_of_them_not_equal() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_on_two_comparisons_one_of_them_not_equal.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price]), JoinKind.INNER, {a, t|(($a.total_account != $t.account) && ($a.total == $t.price))})->select(~[total_account, sym])\n}\n", "finance_group_by/trade_group_by/join_on_two_comparisons_one_of_them_not_equal"), false, false);
    }

    @Test
    public void t_join_right_keeps_every_row_of_the_right() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/join_right_keeps_every_row_of_the_right.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->join(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account]), JoinKind.RIGHT, {t, a|($t.dear_account == $a.total_account)})->select(~[total_account, dear_sym])->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/join_right_keeps_every_row_of_the_right"), true, false);
    }

    @Test
    public void t_median_price_of_all_the_trades() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/median_price_of_all_the_trades.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|$x.price, _1: x|$x.price])->aggregate(~[median: x|$x._0 : y|$y->percentile(0.5, true, true), p90: x|$x._1 : y|$y->percentile(0.9, true, false)])\n}\n", "finance_group_by/trade_group_by/median_price_of_all_the_trades"), false, false);
    }

    @Test
    public void t_median_price_per_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/median_price_per_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.5, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/median_price_per_account"), true, false);
    }

    @Test
    public void t_not_exists_keeps_the_rows_that_have_none() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/not_exists_keeps_the_rows_that_have_none.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->filter(r|!(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account))))->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/not_exists_keeps_the_rows_that_have_none"), true, false);
    }

    @Test
    public void t_percentile_of_an_expression() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/percentile_of_an_expression.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Percentile Expression': x|$x._1 : y|$y->percentile(0.5, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/percentile_of_an_expression"), true, false);
    }

    @Test
    public void t_percentile_price_from_the_largest_value() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/percentile_price_from_the_largest_value.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.25, false, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/percentile_price_from_the_largest_value"), true, false);
    }

    @Test
    public void t_percentile_price_interpolates_between_the_values() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/percentile_price_interpolates_between_the_values.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Percentile Price': x|$x._1 : y|$y->percentile(0.25, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/percentile_price_interpolates_between_the_values"), true, false);
    }

    @Test
    public void t_quantile_price_by_inverted_cdf_is_a_value_that_is_there() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/quantile_price_by_inverted_cdf_is_a_value_that_is_there.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Quantile Price': x|$x._1 : y|$y->percentile(0.9, true, false)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/quantile_price_by_inverted_cdf_is_a_value_that_is_there"), true, false);
    }

    @Test
    public void t_quantile_price_is_the_percentile_as_numpy_names_it() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/quantile_price_is_the_percentile_as_numpy_names_it.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.price])->groupBy(~['Account Name'], ~['Quantile Price': x|$x._1 : y|$y->percentile(0.9, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by/quantile_price_is_the_percentile_as_numpy_names_it"), true, false);
    }

    @Test
    public void t_when_of_a_bare_boolean() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/when_of_a_bare_boolean.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[flag_account: x|$x.account.name, flag_sym: x|$x.symbol, flag_price: x|$x.price, settled: x|$x.isSettled])->extend(~[label: r|if($r.settled, |'settled', |'open')])->select(~[flag_sym, flag_price, label])->sort([ascending(~flag_price)])\n}\n", "finance_group_by/trade_group_by/when_of_a_bare_boolean"), true, false);
    }

    @Test
    public void t_when_of_an_exists() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by/when_of_an_exists.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->groupBy(~[account], ~[total: r|$r.price : y|$y->sum()])->extend(~[total_account: r|$r.account])->select(~[total_account, total])->select(~[total_account])->extend(~[has_a_dear_trade: r|if(spec::Trade.all(%2030-01-01T00:00:00)->project(~[account: x|$x.account.name, sym: x|$x.symbol, price: x|$x.price])->filter(r|($r.price > 350.0))->extend(~[dear_account: r|$r.account])->extend(~[dear_sym: r|$r.sym])->select(~[dear_account, dear_sym])->exists(t|($t.dear_account == $r.total_account)), |'yes', |'no')])->sort([ascending(~total_account)])\n}\n", "finance_group_by/trade_group_by/when_of_an_exists"), true, false);
    }
}
