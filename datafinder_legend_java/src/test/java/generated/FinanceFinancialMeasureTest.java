package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/financial_measure: do not edit.
public class FinanceFinancialMeasureTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_decimal_is_equal_to_a_decimal() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_decimal_is_in_a_list_of_decimals() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_decimal_is_in_a_list_with_a_missing_value_in_the_data() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_decimal_is_not_in_a_list_and_matches_a_missing_value() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_missing_decimal_is_filled_and_a_function_of_it_is_missing() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_sum_of_decimals_has_no_rounding_error() {}

    @Test
    public void t_a_value_with_16_digits_is_exact() throws Exception {
        LegendHarness.assertRows("finance/expected/financial_measure/a_value_with_16_digits_is_exact.csv", LegendHarness.run("finance/models/finance_mapping_FinancialMeasure.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FinancialMeasure.all(%2023-12-01T12:00:00, %2023-01-17)->filter(x|($x.measureValue > 1000000))->project(~['Measure Value': x|$x.measureValue])\n}\n", "finance/financial_measure/a_value_with_16_digits_is_exact"), false, false);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_abs_ceil_and_floor_of_a_decimal() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_arithmetic_of_a_decimal_with_a_decimal_and_an_integer_is_exact() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_average_of_every_measure() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_division_of_a_decimal_by_an_integer_and_by_a_decimal() {}

    @Test
    public void t_measure_on_jan15_before_update() throws Exception {
        LegendHarness.assertRows("finance/expected/financial_measure/measure_on_jan15_before_update.csv", LegendHarness.run("finance/models/finance_mapping_FinancialMeasure.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FinancialMeasure.all(%2023-01-12T12:00:00, %2023-01-15)->project(~['Measure Value': x|$x.measureValue])\n}\n", "finance/financial_measure/measure_on_jan15_before_update"), false, false);
    }

    @Test
    public void t_measure_on_jan15_current() throws Exception {
        LegendHarness.assertRows("finance/expected/financial_measure/measure_on_jan15_current.csv", LegendHarness.run("finance/models/finance_mapping_FinancialMeasure.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FinancialMeasure.all(%2023-12-01T12:00:00, %2023-01-15)->project(~['Measure Type': x|$x.measureType, 'Measure Value': x|$x.measureValue])\n}\n", "finance/financial_measure/measure_on_jan15_current"), false, false);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_measures_largest_first() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_mod_of_a_decimal_is_never_negative() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_power_square_root_exponential_and_logarithm_of_a_positive_decimal() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_quantiles_of_decimals_interpolated_and_nearest() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_round_of_a_decimal_to_places_that_include_ties_and_tens() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_smallest_and_largest_measure() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_standard_deviation_and_variance_of_decimals() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_sum_of_every_measure() {}

    @Test
    public void t_the_measure_of_each_account() throws Exception {
        LegendHarness.assertRows("finance/expected/financial_measure/the_measure_of_each_account.csv", LegendHarness.run("finance/models/finance_mapping_FinancialMeasure.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FinancialMeasure.all(%2023-12-01T12:00:00, %2023-01-16)->filter(x|($x.measureValue < 0))->project(~['Account Name': x|$x.account.name, 'Measure Value': x|$x.measureValue])\n}\n", "finance/financial_measure/the_measure_of_each_account"), false, false);
    }
}
