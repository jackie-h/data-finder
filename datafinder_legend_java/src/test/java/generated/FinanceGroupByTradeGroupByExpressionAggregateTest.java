package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance_group_by/trade_group_by_expression_aggregate: do not edit.
public class FinanceGroupByTradeGroupByExpressionAggregateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance_group_by");
    }

    @Test
    public void t_count_of_a_conditional_counts_the_values_that_are_there() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/count_of_a_conditional_counts_the_values_that_are_there.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|if(($x.price > 250.0), |$x.price, |[])])->groupBy(~['Account Name'], ~['Count Expression': x|$x._1 : y|$y->count()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/count_of_a_conditional_counts_the_values_that_are_there"), true, false);
    }

    @Test
    public void t_count_of_an_expression() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/count_of_an_expression.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Count Expression': x|$x._1 : y|$y->count()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/count_of_an_expression"), true, false);
    }

    @Test
    public void t_min_of_a_conditional_is_missing_for_a_group_of_no_values() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/min_of_a_conditional_is_missing_for_a_group_of_no_values.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|if(($x.price > 250.0), |$x.price, |[])])->groupBy(~['Account Name'], ~['Min Expression': x|$x._1 : y|$y->min()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/min_of_a_conditional_is_missing_for_a_group_of_no_values"), true, false);
    }

    @Test
    public void t_min_of_an_expression() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/min_of_an_expression.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price + 1)])->groupBy(~['Account Name'], ~['Min Expression': x|$x._1 : y|$y->min()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/min_of_an_expression"), true, false);
    }

    @Test
    public void t_min_of_the_length_of_a_symbol() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/min_of_the_length_of_a_symbol.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.symbol->length()])->groupBy(~['Account Name'], ~['Min Expression': x|$x._1 : y|$y->min()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/min_of_the_length_of_a_symbol"), true, false);
    }

    @Test
    public void t_percentile_of_an_expression_from_the_largest_value() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/percentile_of_an_expression_from_the_largest_value.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Percentile Expression': x|$x._1 : y|$y->percentile(0.25, false, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/percentile_of_an_expression_from_the_largest_value"), true, false);
    }

    @Test
    public void t_population_std_of_an_expression_is_zero_for_a_group_of_one() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/population_std_of_an_expression_is_zero_for_a_group_of_one.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Std Expression': x|$x._1 : y|$y->stdDevPopulation()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/population_std_of_an_expression_is_zero_for_a_group_of_one"), true, false);
    }

    @Test
    public void t_population_var_of_an_expression_is_zero_for_a_group_of_one() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/population_var_of_an_expression_is_zero_for_a_group_of_one.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Var Expression': x|$x._1 : y|$y->variancePopulation()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/population_var_of_an_expression_is_zero_for_a_group_of_one"), true, false);
    }

    @Test
    public void t_quantile_of_an_expression_by_inverted_cdf_is_a_value_that_is_there() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/quantile_of_an_expression_by_inverted_cdf_is_a_value_that_is_there.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Quantile Expression': x|$x._1 : y|$y->percentile(0.25, true, false)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/quantile_of_an_expression_by_inverted_cdf_is_a_value_that_is_there"), true, false);
    }

    @Test
    public void t_quantile_of_an_expression_interpolates() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/quantile_of_an_expression_interpolates.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Quantile Expression': x|$x._1 : y|$y->percentile(0.25, true, true)])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/quantile_of_an_expression_interpolates"), true, false);
    }

    @Test
    public void t_sample_std_of_an_expression_is_missing_for_a_group_of_one() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/sample_std_of_an_expression_is_missing_for_a_group_of_one.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Std Expression': x|$x._1 : y|$y->stdDevSample()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/sample_std_of_an_expression_is_missing_for_a_group_of_one"), true, false);
    }

    @Test
    public void t_sample_var_of_an_expression_is_missing_for_a_group_of_one() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/sample_var_of_an_expression_is_missing_for_a_group_of_one.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Var Expression': x|$x._1 : y|$y->varianceSample()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/sample_var_of_an_expression_is_missing_for_a_group_of_one"), true, false);
    }

    @Test
    public void t_statistics_of_an_expression_over_every_trade() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/statistics_of_an_expression_over_every_trade.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|($x.price * 2), _1: x|($x.price * 2), _2: x|($x.price * 2), _3: x|($x.price * 2), _4: x|($x.price * 2)])->aggregate(~[n: x|$x._0 : y|$y->count(), smallest: x|$x._1 : y|$y->min(), std: x|$x._2 : y|$y->stdDevSample(), var: x|$x._3 : y|$y->varianceSample(), q25: x|$x._4 : y|$y->percentile(0.25, true, true)])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/statistics_of_an_expression_over_every_trade"), false, false);
    }

    @Test
    public void t_std_of_a_conditional_is_missing_for_a_group_of_fewer_than_two_values() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/std_of_a_conditional_is_missing_for_a_group_of_fewer_than_two_values.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|if(($x.price > 250.0), |$x.price, |[])])->groupBy(~['Account Name'], ~['Std Expression': x|$x._1 : y|$y->stdDevSample()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/std_of_a_conditional_is_missing_for_a_group_of_fewer_than_two_values"), true, false);
    }

    @Test
    public void t_std_of_the_length_of_a_symbol() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/std_of_the_length_of_a_symbol.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.symbol->length()])->groupBy(~['Account Name'], ~['Std Expression': x|$x._1 : y|$y->stdDevSample()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/std_of_the_length_of_a_symbol"), true, false);
    }
}
