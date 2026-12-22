package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/table_milestoning/table_milestoning_rate: do not edit.
public class TableMilestoningTableMilestoningRateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("table_milestoning");
    }

    @Test
    public void t_a_business_infinity_of_the_table_ends_the_range_in_that_date() throws Exception {
        LegendHarness.assertRows("table_milestoning/expected/table_milestoning_rate/a_business_infinity_of_the_table_ends_the_range_in_that_date.csv", LegendHarness.run("table_milestoning/models/table_milestoning_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2024-06-02, %2024-06-01)->project(~[Code: x|$x.code, Rate: x|$x.rate])->sort([ascending(~Code)])\n}\n", "table_milestoning/table_milestoning_rate/a_business_infinity_of_the_table_ends_the_range_in_that_date"), true, false);
    }

    @Test
    public void t_a_rate_is_there_before_its_range_ends() throws Exception {
        LegendHarness.assertRows("table_milestoning/expected/table_milestoning_rate/a_rate_is_there_before_its_range_ends.csv", LegendHarness.run("table_milestoning/models/table_milestoning_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%2024-06-02, %2024-04-01)->project(~[Code: x|$x.code, Rate: x|$x.rate])->sort([ascending(~Code)])\n}\n", "table_milestoning/table_milestoning_rate/a_rate_is_there_before_its_range_ends"), true, false);
    }
}
