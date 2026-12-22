package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/business_range_infinity/business_range_infinity_rate: do not edit.
public class BusinessRangeInfinityBusinessRangeInfinityRateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("business_range_infinity");
    }

    @Test
    public void t_a_date_infinity_accepts_no_null_end() throws Exception {
        LegendHarness.assertRows("business_range_infinity/expected/business_range_infinity_rate/a_date_infinity_accepts_no_null_end.csv", LegendHarness.run("business_range_infinity/models/business_range_infinity_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "business_range_infinity/business_range_infinity_rate/a_date_infinity_accepts_no_null_end"), true, false);
    }

    @Test
    public void t_a_row_that_ends_at_the_date_infinity_applies_to_a_far_later_date() throws Exception {
        LegendHarness.assertRows("business_range_infinity/expected/business_range_infinity_rate/a_row_that_ends_at_the_date_infinity_applies_to_a_far_later_date.csv", LegendHarness.run("business_range_infinity/models/business_range_infinity_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2999-01-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "business_range_infinity/business_range_infinity_rate/a_row_that_ends_at_the_date_infinity_applies_to_a_far_later_date"), true, false);
    }
}
