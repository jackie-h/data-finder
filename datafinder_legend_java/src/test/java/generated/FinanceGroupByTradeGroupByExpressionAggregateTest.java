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
    @Ignore("count on a when")
    public void t_count_of_a_conditional_counts_the_values_that_are_there() {}

    @Test
    public void t_count_of_an_expression() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/count_of_an_expression.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price * 2)])->groupBy(~['Account Name'], ~['Count Expression': x|$x._1 : y|$y->count()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/count_of_an_expression"), true);
    }

    @Test
    @Ignore("min on a when")
    public void t_min_of_a_conditional_is_missing_for_a_group_of_no_values() {}

    @Test
    public void t_min_of_an_expression() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/min_of_an_expression.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|($x.price + 1)])->groupBy(~['Account Name'], ~['Min Expression': x|$x._1 : y|$y->min()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/min_of_an_expression"), true);
    }

    @Test
    public void t_min_of_the_length_of_a_symbol() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/min_of_the_length_of_a_symbol.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.symbol->length()])->groupBy(~['Account Name'], ~['Min Length Symbol': x|$x._1 : y|$y->min()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/min_of_the_length_of_a_symbol"), true);
    }

    @Test
    @Ignore("the keywords of percentile")
    public void t_percentile_of_an_expression_from_the_largest_value() {}

    @Test
    @Ignore("the keywords of std")
    public void t_population_std_of_an_expression_is_zero_for_a_group_of_one() {}

    @Test
    @Ignore("the keywords of var")
    public void t_population_var_of_an_expression_is_zero_for_a_group_of_one() {}

    @Test
    @Ignore("the keywords of quantile")
    public void t_quantile_of_an_expression_by_inverted_cdf_is_a_value_that_is_there() {}

    @Test
    @Ignore("the column function quantile")
    public void t_quantile_of_an_expression_interpolates() {}

    @Test
    @Ignore("the column function std")
    public void t_sample_std_of_an_expression_is_missing_for_a_group_of_one() {}

    @Test
    @Ignore("the column function var")
    public void t_sample_var_of_an_expression_is_missing_for_a_group_of_one() {}

    @Test
    @Ignore("the column function std")
    public void t_statistics_of_an_expression_over_every_trade() {}

    @Test
    @Ignore("std on a when")
    public void t_std_of_a_conditional_is_missing_for_a_group_of_fewer_than_two_values() {}

    @Test
    public void t_std_of_the_length_of_a_symbol() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_expression_aggregate/std_of_the_length_of_a_symbol.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~['Account Name': x|$x.account.name, _1: x|$x.symbol->length()])->groupBy(~['Account Name'], ~['Std Length Symbol': x|$x._1 : y|$y->stdDevSample()])->sort([ascending(~'Account Name')])\n}\n", "finance_group_by/trade_group_by_expression_aggregate/std_of_the_length_of_a_symbol"), true);
    }
}
