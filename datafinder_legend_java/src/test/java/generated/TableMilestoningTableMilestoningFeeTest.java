package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/table_milestoning/table_milestoning_fee: do not edit.
public class TableMilestoningTableMilestoningFeeTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("table_milestoning");
    }

    @Test
    public void t_a_business_date_is_the_day_and_not_a_range() throws Exception {
        LegendHarness.assertRows("table_milestoning/expected/table_milestoning_fee/a_business_date_is_the_day_and_not_a_range.csv", LegendHarness.run("table_milestoning/models/table_milestoning_mapping_Fee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Fee.all(%2024-06-02, %2024-06-02)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "table_milestoning/table_milestoning_fee/a_business_date_is_the_day_and_not_a_range"), true, false);
    }

    @Test
    public void t_a_business_date_takes_the_place_of_a_business_range() throws Exception {
        LegendHarness.assertRows("table_milestoning/expected/table_milestoning_fee/a_business_date_takes_the_place_of_a_business_range.csv", LegendHarness.run("table_milestoning/models/table_milestoning_mapping_Fee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Fee.all(%2024-06-02, %2024-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "table_milestoning/table_milestoning_fee/a_business_date_takes_the_place_of_a_business_range"), true, false);
    }
}
