package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance_numeric/trade_arithmetic: do not edit.
public class FinanceNumericTradeArithmeticTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance_numeric");
    }

    @Test
    public void t_a_column_combined_with_itself_in_a_chain() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/a_column_combined_with_itself_in_a_chain.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[minus: x|(($x.price - $x.price) - 1), ratio: x|(($x.price / $x.price) * 2), plus: x|($x.price + ($x.price + 1))])\n}\n", "finance_numeric/trade_arithmetic/a_column_combined_with_itself_in_a_chain"), false, false);
    }

    @Test
    public void t_a_column_divided_by_an_expression_of_itself() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/a_column_divided_by_an_expression_of_itself.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.price / ($x.price * 2))])\n}\n", "finance_numeric/trade_arithmetic/a_column_divided_by_an_expression_of_itself"), false, false);
    }

    @Test
    public void t_a_constant_times_and_divided_by_a_column() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/a_constant_times_and_divided_by_a_column.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[times: x|(1.5 * $x.price), divided: x|(18 / $x.price)])\n}\n", "finance_numeric/trade_arithmetic/a_constant_times_and_divided_by_a_column"), false, false);
    }

    @Test
    public void t_a_number_divided_by_a_column() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/a_number_divided_by_a_column.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|(72 / $x.price)])\n}\n", "finance_numeric/trade_arithmetic/a_number_divided_by_a_column"), false, false);
    }

    @Test
    public void t_a_number_minus_a_column() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/a_number_minus_a_column.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|(100 - $x.price)])\n}\n", "finance_numeric/trade_arithmetic/a_number_minus_a_column"), false, false);
    }

    @Test
    public void t_add_a_number() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/add_a_number.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.price + 1.5)])\n}\n", "finance_numeric/trade_arithmetic/add_a_number"), false, false);
    }

    @Test
    public void t_arithmetic_of_aggregates() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/arithmetic_of_aggregates.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[_0: x|$x.price, _1: x|$x.price])->aggregate(~['double the sum': x|$x._0 : y|($y->sum() * 2), mean: x|$x._1 : y|($y->sum() / $y->count())])\n}\n", "finance_numeric/trade_arithmetic/arithmetic_of_aggregates"), false, false);
    }

    @Test
    public void t_arithmetic_on_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/arithmetic_on_a_function_of_a_column.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, Expression: x|($x.price->abs() * 2)])\n}\n", "finance_numeric/trade_arithmetic/arithmetic_on_a_function_of_a_column"), false, false);
    }

    @Test
    public void t_arithmetic_on_the_length_of_a_string() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/arithmetic_on_the_length_of_a_string.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.symbol->length() * 10)])\n}\n", "finance_numeric/trade_arithmetic/arithmetic_on_the_length_of_a_string"), false, false);
    }

    @Test
    public void t_divide_by_a_number() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/divide_by_a_number.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.price / 4)])\n}\n", "finance_numeric/trade_arithmetic/divide_by_a_number"), false, false);
    }

    @Test
    public void t_multiply_by_a_number() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/multiply_by_a_number.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol, Expression: x|($x.price * 2)])\n}\n", "finance_numeric/trade_arithmetic/multiply_by_a_number"), false, false);
    }

    @Test
    public void t_no_parentheses_where_they_are_not_needed() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/no_parentheses_where_they_are_not_needed.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.price + 2)])\n}\n", "finance_numeric/trade_arithmetic/no_parentheses_where_they_are_not_needed"), false, false);
    }

    @Test
    public void t_numeric_functions_chain() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/numeric_functions_chain.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~['Floor Sqrt Price': x|$x.price->sqrt()->floor()])\n}\n", "finance_numeric/trade_arithmetic/numeric_functions_chain"), false, false);
    }

    @Test
    public void t_numeric_functions_chain_with_an_argument() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/numeric_functions_chain_with_an_argument.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~['Power Sqrt Price': x|$x.price->sqrt()->pow(2)])\n}\n", "finance_numeric/trade_arithmetic/numeric_functions_chain_with_an_argument"), false, false);
    }

    @Test
    public void t_one_column_times_another() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/one_column_times_another.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.price * $x.account.id)])\n}\n", "finance_numeric/trade_arithmetic/one_column_times_another"), false, false);
    }

    @Test
    public void t_parentheses_where_the_operators_need_them() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/parentheses_where_the_operators_need_them.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|(($x.price + 1) * 2)])\n}\n", "finance_numeric/trade_arithmetic/parentheses_where_the_operators_need_them"), false, false);
    }

    @Test
    public void t_text_to_number_to_arithmetic() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/text_to_number_to_arithmetic.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.symbol->toLower()->length() + 1)])\n}\n", "finance_numeric/trade_arithmetic/text_to_number_to_arithmetic"), false, false);
    }

    @Test
    public void t_the_right_side_of_a_subtraction_is_parenthesised() throws Exception {
        LegendHarness.assertRows("finance_numeric/expected/trade_arithmetic/the_right_side_of_a_subtraction_is_parenthesised.csv", LegendHarness.run("finance_numeric/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Expression: x|($x.price - ($x.price - 2))])\n}\n", "finance_numeric/trade_arithmetic/the_right_side_of_a_subtraction_is_parenthesised"), false, false);
    }
}
