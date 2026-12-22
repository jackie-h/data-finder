package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/branch: do not edit.
public class FinanceBranchTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2023-12-01 12:00:00').name])->sort([ascending(~City)])\n}\n", "finance/branch/non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given"), true, false);
    }

    @Test
    public void t_non_milestoned_root_reads_the_earlier_version_at_an_earlier_time() throws Exception {
        LegendHarness.assertRows("finance/expected/branch/non_milestoned_root_reads_the_earlier_version_at_an_earlier_time.csv", LegendHarness.run("finance/models/finance_mapping_Branch.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Branch.all()->project(~[City: x|$x.city, 'Accounts Name': x|$x.accounts->filter(e|$e.processing_time == '2021-06-01 12:00:00').name])->sort([ascending(~City)])\n}\n", "finance/branch/non_milestoned_root_reads_the_earlier_version_at_an_earlier_time"), true, false);
    }
}
