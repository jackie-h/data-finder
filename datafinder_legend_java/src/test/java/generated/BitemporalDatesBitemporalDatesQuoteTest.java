package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/bitemporal_dates/bitemporal_dates_quote: do not edit.
public class BitemporalDatesBitemporalDatesQuoteTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("bitemporal_dates");
    }

    @Test
    public void t_a_date_infinity_on_one_axis_and_a_datetime_on_the_other_accept_no_null_end() throws Exception {
        LegendHarness.assertRows("bitemporal_dates/expected/bitemporal_dates_quote/a_date_infinity_on_one_axis_and_a_datetime_on_the_other_accept_no_null_end.csv", LegendHarness.run("bitemporal_dates/models/bitemporal_dates_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "bitemporal_dates/bitemporal_dates_quote/a_date_infinity_on_one_axis_and_a_datetime_on_the_other_accept_no_null_end"), true, false);
    }

    @Test
    public void t_a_processing_time_before_a_row_was_replaced_gets_the_earlier_version() throws Exception {
        LegendHarness.assertRows("bitemporal_dates/expected/bitemporal_dates_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version.csv", LegendHarness.run("bitemporal_dates/models/bitemporal_dates_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2020-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "bitemporal_dates/bitemporal_dates_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version"), true, false);
    }

    @Test
    public void t_a_row_that_ended_on_the_business_axis_is_not_found_later() throws Exception {
        LegendHarness.assertRows("bitemporal_dates/expected/bitemporal_dates_quote/a_row_that_ended_on_the_business_axis_is_not_found_later.csv", LegendHarness.run("bitemporal_dates/models/bitemporal_dates_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2023-01-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "bitemporal_dates/bitemporal_dates_quote/a_row_that_ended_on_the_business_axis_is_not_found_later"), true, false);
    }
}
