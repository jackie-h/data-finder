package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/bitemporal_infinity/bitemporal_infinity_quote: do not edit.
public class BitemporalInfinityBitemporalInfinityQuoteTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("bitemporal_infinity");
    }

    @Test
    public void t_a_processing_time_before_a_row_was_replaced_gets_the_earlier_version() throws Exception {
        LegendHarness.assertRows("bitemporal_infinity/expected/bitemporal_infinity_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version.csv", LegendHarness.run("bitemporal_infinity/models/bitemporal_infinity_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2020-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "bitemporal_infinity/bitemporal_infinity_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version"), true, false);
    }

    @Test
    public void t_a_row_with_a_null_business_end_applies_to_any_later_date() throws Exception {
        LegendHarness.assertRows("bitemporal_infinity/expected/bitemporal_infinity_quote/a_row_with_a_null_business_end_applies_to_any_later_date.csv", LegendHarness.run("bitemporal_infinity/models/bitemporal_infinity_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2023-01-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "bitemporal_infinity/bitemporal_infinity_quote/a_row_with_a_null_business_end_applies_to_any_later_date"), true, false);
    }

    @Test
    public void t_only_the_axis_with_no_infinity_accepts_a_null_end() throws Exception {
        LegendHarness.assertRows("bitemporal_infinity/expected/bitemporal_infinity_quote/only_the_axis_with_no_infinity_accepts_a_null_end.csv", LegendHarness.run("bitemporal_infinity/models/bitemporal_infinity_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "bitemporal_infinity/bitemporal_infinity_quote/only_the_axis_with_no_infinity_accepts_a_null_end"), true, false);
    }
}
