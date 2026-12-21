package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/financial_measure_window: do not edit.
public class FinanceFinancialMeasureWindowTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_running_minimum_and_maximum_of_decimals() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_running_sum_of_decimals_gives_rows_that_tie_the_same_sum() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_a_running_sum_of_decimals_in_each_account_has_no_rounding_error() {}
}
