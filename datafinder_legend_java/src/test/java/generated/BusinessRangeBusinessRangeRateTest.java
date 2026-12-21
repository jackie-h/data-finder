package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/business_range/business_range_rate: do not edit.
public class BusinessRangeBusinessRangeRateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("business_range");
    }

    @Test
    public void t_a_date_before_every_row_finds_nothing() throws Exception {
        LegendHarness.assertRows("business_range/expected/business_range_rate/a_date_before_every_row_finds_nothing.csv", LegendHarness.run("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2019-01-01)->project(~[Code: x|$x.code])\n}\n", "business_range/business_range_rate/a_date_before_every_row_finds_nothing"), false);
    }

    @Test
    public void t_a_later_date_gets_the_later_version() throws Exception {
        LegendHarness.assertRows("business_range/expected/business_range_rate/a_later_date_gets_the_later_version.csv", LegendHarness.run("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "business_range/business_range_rate/a_later_date_gets_the_later_version"), true);
    }

    @Test
    public void t_a_null_end_is_open_ended() throws Exception {
        LegendHarness.assertRows("business_range/expected/business_range_rate/a_null_end_is_open_ended.csv", LegendHarness.run("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2099-01-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])\n}\n", "business_range/business_range_rate/a_null_end_is_open_ended"), false);
    }

    @Test
    @Ignore("the finder method find_for_date_range")
    public void t_every_version_overlapping_a_range() {}

    @Test
    public void t_the_end_date_is_not_in_the_range() throws Exception {
        LegendHarness.assertRows("business_range/expected/business_range_rate/the_end_date_is_not_in_the_range.csv", LegendHarness.run("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2021-01-01)->filter(x|($x.code == 'AAA'))->project(~[Code: x|$x.code, Amount: x|$x.amount])\n}\n", "business_range/business_range_rate/the_end_date_is_not_in_the_range"), false);
    }

    @Test
    @Ignore("the finder method business_thru")
    public void t_the_range_can_be_filtered_on() {}

    @Test
    @Ignore("the finder method business_from")
    public void t_the_range_of_a_version_is_read_from_its_columns() {}

    @Test
    public void t_the_version_in_range_on_a_date() throws Exception {
        LegendHarness.assertRows("business_range/expected/business_range_rate/the_version_in_range_on_a_date.csv", LegendHarness.run("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2020-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "business_range/business_range_rate/the_version_in_range_on_a_date"), true);
    }
}
