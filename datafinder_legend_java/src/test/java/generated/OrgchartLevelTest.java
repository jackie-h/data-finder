package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/level: do not edit.
public class OrgchartLevelTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_date_as_the_processing_time() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/a_date_as_the_processing_time.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2023-06-01)->project(~[Id: x|$x.id, Level: x|$x.level, Band: x|$x.band])->sort([ascending(~Id)])\n}\n", "orgchart/level/a_date_as_the_processing_time"), true, false);
    }

    @Test
    public void t_a_date_as_the_processing_time_on_the_day_a_row_was_replaced() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/a_date_as_the_processing_time_on_the_day_a_row_was_replaced.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-01-01)->project(~[Id: x|$x.id, Level: x|$x.level, Band: x|$x.band])->sort([ascending(~Id)])\n}\n", "orgchart/level/a_date_as_the_processing_time_on_the_day_a_row_was_replaced"), true, false);
    }

    @Test
    public void t_a_datetime_at_midnight_as_the_processing_time() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/a_datetime_at_midnight_as_the_processing_time.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-01-01T00:00:00)->project(~[Id: x|$x.id, Level: x|$x.level, Band: x|$x.band])->sort([ascending(~Id)])\n}\n", "orgchart/level/a_datetime_at_midnight_as_the_processing_time"), true, false);
    }

    @Test
    public void t_a_difference_of_a_difference_takes_its_brackets_where_they_are() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/a_difference_of_a_difference_takes_its_brackets_where_they_are.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, left: x|(($x.level - $x.band) - 1), right: x|($x.level - ($x.band - 1))])->sort([ascending(~Id)])\n}\n", "orgchart/level/a_difference_of_a_difference_takes_its_brackets_where_they_are"), true, false);
    }

    @Test
    public void t_a_product_inside_a_sum_needs_no_brackets() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/a_product_inside_a_sum_needs_no_brackets.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, sum: x|($x.level + ($x.band * 2))])->sort([ascending(~Id)])\n}\n", "orgchart/level/a_product_inside_a_sum_needs_no_brackets"), true, false);
    }

    @Test
    public void t_a_sum_inside_a_product_needs_brackets() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/a_sum_inside_a_product_needs_brackets.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, product: x|($x.level * ($x.band + 1))])->sort([ascending(~Id)])\n}\n", "orgchart/level/a_sum_inside_a_product_needs_brackets"), true, false);
    }

    @Test
    public void t_an_expression_of_a_column_is_less_than_another_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/an_expression_of_a_column_is_less_than_another_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->filter(x|(($x.level * 2) < $x.band))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/level/an_expression_of_a_column_is_less_than_another_column"), true, false);
    }

    @Test
    public void t_an_integer_column_is_none() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/an_integer_column_is_none.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->filter(x|$x.band->isEmpty())->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/level/an_integer_column_is_none"), true, false);
    }

    @Test
    public void t_an_integer_column_is_not_equal_to_a_value() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/an_integer_column_is_not_equal_to_a_value.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->filter(x|($x.band != 5))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/level/an_integer_column_is_not_equal_to_a_value"), true, false);
    }

    @Test
    public void t_an_integer_column_is_not_none() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/an_integer_column_is_not_none.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->filter(x|$x.band->isNotEmpty())->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/level/an_integer_column_is_not_none"), true, false);
    }

    @Test
    public void t_sorted_by_an_arithmetic_expression() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/sorted_by_an_arithmetic_expression.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, _s0: x|($x.band - $x.level)])->sort([ascending(~_s0), ascending(~Id)])->select(~[Id])\n}\n", "orgchart/level/sorted_by_an_arithmetic_expression"), true, false);
    }

    @Test
    public void t_two_integer_columns_compared() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/two_integer_columns_compared.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, lt: x|($x.level < $x.band), lte: x|($x.level <= $x.band), gt: x|($x.level > $x.band), gte: x|($x.level >= $x.band), eq: x|($x.level == $x.band), ne: x|($x.level != $x.band)])->sort([ascending(~Id)])\n}\n", "orgchart/level/two_integer_columns_compared"), true, false);
    }

    @Test
    public void t_two_integer_columns_compared_as_they_were() throws Exception {
        LegendHarness.assertRows("orgchart/expected/level/two_integer_columns_compared_as_they_were.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Level.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Level.all(%2023-06-01T00:00:00)->project(~[Id: x|$x.id, lt: x|($x.level < $x.band), lte: x|($x.level <= $x.band), gt: x|($x.level > $x.band), gte: x|($x.level >= $x.band), eq: x|($x.level == $x.band), ne: x|($x.level != $x.band)])->sort([ascending(~Id)])\n}\n", "orgchart/level/two_integer_columns_compared_as_they_were"), true, false);
    }
}
