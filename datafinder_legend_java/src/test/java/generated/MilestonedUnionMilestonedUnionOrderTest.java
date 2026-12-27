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
    public void t_a_milestoned_step_is_found_for_each_pair_of_sets_and_is_missing_where_the_date_has_no_row() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/a_milestoned_step_is_found_for_each_pair_of_sets_and_is_missing_where_the_date_has_no_row.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->project(~[Id: x|$x.id, 'Product Name': x|$x.product(%2015-08-26).name])->sort([ascending(~Id)])\n}\n", "milestoned_union/milestoned_union_order/a_milestoned_step_is_found_for_each_pair_of_sets_and_is_missing_where_the_date_has_no_row"), true, false);
    }

    @Test
    public void t_a_milestoned_step_reached_through_another_is_two_joins_when_it_is_filtered_and_read() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/a_milestoned_step_reached_through_another_is_two_joins_when_it_is_filtered_and_read.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).classification.description == 'STOCK DESC-V2'))->project(~['Product Classification Type': x|$x.product(%2015-08-26).classification.type])\n}\n", "milestoned_union/milestoned_union_order/a_milestoned_step_reached_through_another_is_two_joins_when_it_is_filtered_and_read"), false, false);
    }

    @Test
    public void t_a_milestoned_step_that_is_only_filtered_is_one_join() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/a_milestoned_step_that_is_only_filtered_is_one_join.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).classification.description == 'STOCK DESC-V2'))->project(~[Id: x|$x.id])\n}\n", "milestoned_union/milestoned_union_order/a_milestoned_step_that_is_only_filtered_is_one_join"), false, false);
    }

    @Test
    public void t_a_milestoned_step_that_is_only_read_is_one_join() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/a_milestoned_step_that_is_only_read_is_one_join.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->project(~[Id: x|$x.id, 'Product Classification Type': x|$x.product(%2015-08-26).classification.type])->sort([ascending(~Id)])\n}\n", "milestoned_union/milestoned_union_order/a_milestoned_step_that_is_only_read_is_one_join"), true, false);
    }

    @Test
    public void t_a_union_finds_each_row_for_each_of_its_sets() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/a_union_finds_each_row_for_each_of_its_sets.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "milestoned_union/milestoned_union_order/a_union_finds_each_row_for_each_of_its_sets"), true, false);
    }

    @Test
    public void t_every_column_that_is_read_shares_the_join_of_the_step_that_is_not_the_filter() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/every_column_that_is_read_shares_the_join_of_the_step_that_is_not_the_filter.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).classification.description == 'STOCK DESC-V2'))->project(~['Product Classification Type': x|$x.product(%2015-08-26).classification.type, 'Product Classification Description': x|$x.product(%2015-08-26).classification.description])\n}\n", "milestoned_union/milestoned_union_order/every_column_that_is_read_shares_the_join_of_the_step_that_is_not_the_filter"), false, false);
    }

    @Test
    public void t_the_first_milestoned_step_is_one_join_for_the_filter_and_the_columns() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/the_first_milestoned_step_is_one_join_for_the_filter_and_the_columns.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).name == 'ProductName1'))->project(~['Product Id': x|$x.product(%2015-08-26).id])\n}\n", "milestoned_union/milestoned_union_order/the_first_milestoned_step_is_one_join_for_the_filter_and_the_columns"), false, false);
    }

    @Test
    public void t_the_same_milestoned_step_written_twice_is_one_join() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/the_same_milestoned_step_written_twice_is_one_join.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).name == 'ProductName1'))->project(~['Product Id': x|$x.product(%2015-08-26).id])\n}\n", "milestoned_union/milestoned_union_order/the_same_milestoned_step_written_twice_is_one_join"), false, false);
    }

    @Test
    public void t_the_same_milestoned_step_written_twice_is_one_join_when_the_column_is_the_condition() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/the_same_milestoned_step_written_twice_is_one_join_when_the_column_is_the_condition.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).name == 'ProductName1'))->project(~['Product Name': x|($x.product(%2015-08-26).name == 'ProductName1')])\n}\n", "milestoned_union/milestoned_union_order/the_same_milestoned_step_written_twice_is_one_join_when_the_column_is_the_condition"), false, false);
    }

    @Test
    public void t_the_same_path_of_two_steps_written_twice_is_the_same_joins() throws Exception {
        LegendHarness.assertRows("milestoned_union/expected/milestoned_union_order/the_same_path_of_two_steps_written_twice_is_the_same_joins.csv", LegendHarness.run("milestoned_union/models/milestoned_union_mapping_Order.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Order.all()->filter(x|($x.product(%2015-08-26).classification.description == 'STOCK DESC-V2'))->project(~['Product Classification Type': x|$x.product(%2015-08-26).classification.type])\n}\n", "milestoned_union/milestoned_union_order/the_same_path_of_two_steps_written_twice_is_the_same_joins"), false, false);
    }
}
