package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_shift: do not edit.
public class OrgchartOrgchartShiftTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    @Ignore("Pure's lag and lead have no fill value for the rows that have no row to read")
    public void t_columns_without_an_alias_are_named_by_what_is_done_to_which_column() {}

    @Test
    @Ignore("Pure's lag and lead have no fill value for the rows that have no row to read")
    public void t_shift_of_a_column_read_through_a_navigation() {}

    @Test
    @Ignore("Pure's lag and lead have no fill value for the rows that have no row to read")
    public void t_shift_of_a_date_fills_with_a_date_where_there_is_no_row() {}
}
