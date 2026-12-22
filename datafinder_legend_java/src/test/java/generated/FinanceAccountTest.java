package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/account: do not edit.
public class FinanceAccountTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_boolean_false() throws Exception {
        LegendHarness.assertRows("finance/expected/account/a_navigation_is_filtered_by_a_boolean_false.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2021-06-01T12:00:00)->project(~[Name: x|$x.name, unsettled: x|$x.trades->filter(e|$e.isSettled == false).symbol])\n}\n", "finance/account/a_navigation_is_filtered_by_a_boolean_false"), false, false);
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_boolean_true() throws Exception {
        LegendHarness.assertRows("finance/expected/account/a_navigation_is_filtered_by_a_boolean_true.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2021-06-01T12:00:00)->project(~[Name: x|$x.name, settled: x|$x.trades->filter(e|$e.isSettled == true).symbol])\n}\n", "finance/account/a_navigation_is_filtered_by_a_boolean_true"), false, false);
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_decimal() throws Exception {
        LegendHarness.assertRows("finance/expected/account/a_navigation_is_filtered_by_a_decimal.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.measures->filter(e|$e.measureValue == 0.10D)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account/a_navigation_is_filtered_by_a_decimal"), false, false);
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_decimal_of_sixteen_digits() throws Exception {
        LegendHarness.assertRows("finance/expected/account/a_navigation_is_filtered_by_a_decimal_of_sixteen_digits.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.measures->filter(e|$e.measureValue == 12345678901234.56D)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account/a_navigation_is_filtered_by_a_decimal_of_sixteen_digits"), false, false);
    }

    @Test
    public void t_a_navigation_is_filtered_by_a_decimal_that_no_measure_has() throws Exception {
        LegendHarness.assertRows("finance/expected/account/a_navigation_is_filtered_by_a_decimal_that_no_measure_has.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->filter(x|$x.measures->filter(e|$e.measureValue == 0.11D)->isNotEmpty())->project(~[Name: x|$x.name])\n}\n", "finance/account/a_navigation_is_filtered_by_a_decimal_that_no_measure_has"), false, false);
    }

    @Test
    public void t_a_value_is_read_through_a_navigation_filtered_by_a_decimal() throws Exception {
        LegendHarness.assertRows("finance/expected/account/a_value_is_read_through_a_navigation_filtered_by_a_decimal.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2024-09-01T12:00:00)->project(~[Name: x|$x.name, on: x|$x.measures->filter(e|$e.measureValue == 0.20D).businessDate, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, on])\n}\n", "finance/account/a_value_is_read_through_a_navigation_filtered_by_a_decimal"), true, false);
    }

    @Test
    public void t_account_by_id() throws Exception {
        LegendHarness.assertRows("finance/expected/account/account_by_id.csv", LegendHarness.run("finance/models/finance_mapping_Account.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Account.all(%2023-12-01T12:00:00)->filter(x|($x.id == 1))->project(~[Id: x|$x.id, Name: x|$x.name])\n}\n", "finance/account/account_by_id"), false, false);
    }
}
