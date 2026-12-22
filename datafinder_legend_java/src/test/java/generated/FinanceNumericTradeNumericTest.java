package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance_numeric/trade_numeric: do not edit.
public class FinanceNumericTradeNumericTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance_numeric");
    }

    @Test
    public void t_a_condition_on_a_double_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/a_condition_on_a_double_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[symbol: x|$x.symbol, big: x|($x.price > 36.0)])->extend(~[listed: r|$r.big->in([true, false])])->extend(~[only_true: r|$r.big->in([true])])->sort([ascending(~symbol)])\n}\n", "finance_numeric/trade_numeric/a_condition_on_a_double_that_is_a_column_of_a_result_is_a_boolean_that_can_be_tested_in_a_list"), true, false);
    }

    @Test
    public void t_abs_negative_price() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/abs_negative_price.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Abs Price': x|$x.price->abs()])\n}\n", "finance_numeric/trade_numeric/abs_negative_price"), false, false);
    }

    @Test
    public void t_ceil_price() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/ceil_price.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol, 'Ceil Price': x|$x.price->ceiling()])\n}\n", "finance_numeric/trade_numeric/ceil_price"), false, false);
    }

    @Test
    public void t_floor_price() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/floor_price.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'MSFT'))->project(~[Symbol: x|$x.symbol, 'Floor Price': x|$x.price->floor()])\n}\n", "finance_numeric/trade_numeric/floor_price"), false, false);
    }

    @Test
    public void t_mod_operator() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/mod_operator.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol, 'Mod Price': x|$x.price->mod(10)])\n}\n", "finance_numeric/trade_numeric/mod_operator"), false, false);
    }

    @Test
    public void t_mod_price_by_10() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/mod_price_by_10.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol, 'Mod Price': x|$x.price->mod(10)])\n}\n", "finance_numeric/trade_numeric/mod_price_by_10"), false, false);
    }

    @Test
    public void t_pow_operator() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/pow_operator.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'TSLA'))->project(~[Symbol: x|$x.symbol, 'Power Price': x|($x.price->pow(2))])\n}\n", "finance_numeric/trade_numeric/pow_operator"), false, false);
    }

    @Test
    public void t_power_price_squared() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/power_price_squared.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'TSLA'))->project(~[Symbol: x|$x.symbol, 'Power Price': x|$x.price->pow(2)])\n}\n", "finance_numeric/trade_numeric/power_price_squared"), false, false);
    }

    @Test
    public void t_price_average() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_average.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|$x.price])->aggregate(~['Average Price': x|$x._0 : y|$y->average()])\n}\n", "finance_numeric/trade_numeric/price_average"), false, false);
    }

    @Test
    public void t_price_eq() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_eq.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.price == 36.0))->project(~[Symbol: x|$x.symbol])\n}\n", "finance_numeric/trade_numeric/price_eq"), false, false);
    }

    @Test
    public void t_price_eq_operator() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_eq_operator.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.price == 36.0))->project(~[Symbol: x|$x.symbol])\n}\n", "finance_numeric/trade_numeric/price_eq_operator"), false, false);
    }

    @Test
    public void t_price_ge() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_ge.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.price >= 36.0))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance_numeric/trade_numeric/price_ge"), true, false);
    }

    @Test
    public void t_price_gt() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_gt.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.price > 36.0))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance_numeric/trade_numeric/price_gt"), true, false);
    }

    @Test
    public void t_price_le() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_le.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.price <= 9.0))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance_numeric/trade_numeric/price_le"), true, false);
    }

    @Test
    public void t_price_lt() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_lt.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.price < 9.0))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance_numeric/trade_numeric/price_lt"), true, false);
    }

    @Test
    public void t_price_max() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_max.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|$x.price])->aggregate(~['Max Price': x|$x._0 : y|$y->max()])\n}\n", "finance_numeric/trade_numeric/price_max"), false, false);
    }

    @Test
    public void t_price_min() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/price_min.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|$x.price])->aggregate(~['Min Price': x|$x._0 : y|$y->min()])\n}\n", "finance_numeric/trade_numeric/price_min"), false, false);
    }

    @Test
    public void t_round_price_no_decimals() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/round_price_no_decimals.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'MSFT'))->project(~[Symbol: x|$x.symbol, 'Round Price': x|$x.price->round()])\n}\n", "finance_numeric/trade_numeric/round_price_no_decimals"), false, false);
    }

    @Test
    public void t_round_price_one_decimal() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/round_price_one_decimal.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Round Price': x|$x.price->round(1)])\n}\n", "finance_numeric/trade_numeric/round_price_one_decimal"), false, false);
    }

    @Test
    public void t_sqrt_price() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/sqrt_price.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'TSLA'))->project(~[Symbol: x|$x.symbol, 'Sqrt Price': x|$x.price->sqrt()])\n}\n", "finance_numeric/trade_numeric/sqrt_price"), false, false);
    }

    @Test
    public void t_trigonometric_and_exponential_functions() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_numeric/trigonometric_and_exponential_functions.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'TSLA'))->project(~['Sin Price': x|$x.price->sin(), 'Cos Price': x|$x.price->cos(), 'Tan Price': x|$x.price->tan(), 'Asin Mod Price': x|$x.price->mod(1)->asin(), 'Acos Mod Price': x|$x.price->mod(1)->acos(), 'Atan Price': x|$x.price->atan(), 'Atan2 Price': x|atan2($x.price, 2), 'Exp Price': x|$x.price->exp(), 'Log Price': x|$x.price->log()])\n}\n", "finance_numeric/trade_numeric/trigonometric_and_exponential_functions"), false, true);
    }
}
