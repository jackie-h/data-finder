package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/milestoned_union/milestoned_union_order: do not edit.
public class MilestonedUnionMilestonedUnionOrderTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("milestoned_union");
    }

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_a_milestoned_step_is_found_for_each_pair_of_sets_and_is_missing_where_the_date_has_no_row() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_a_milestoned_step_reached_through_another_is_two_joins_when_it_is_filtered_and_read() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_a_milestoned_step_that_is_only_filtered_is_one_join() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_a_milestoned_step_that_is_only_read_is_one_join() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_a_step_made_by_another_call_is_another_step_with_joins_of_its_own() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_a_union_finds_each_row_for_each_of_its_sets() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_every_column_that_is_read_shares_the_join_of_the_step_that_is_not_the_filter() {}

    @Test
    @Ignore("the mapping joins to the set of a query (PRODUCT_P), not to a table")
    public void t_the_first_milestoned_step_is_one_join_for_the_filter_and_the_columns() {}
}
