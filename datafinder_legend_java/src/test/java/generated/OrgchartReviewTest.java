package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/review: do not edit.
public class OrgchartReviewTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_boolean_column_is_equal_to_a_comparison() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_is_equal_to_a_comparison.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved == ($x.rating > 2.0)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_is_equal_to_a_comparison"), true, false);
    }

    @Test
    public void t_a_boolean_column_is_equal_to_another_boolean_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_is_equal_to_another_boolean_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved == $x.signedOff))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_is_equal_to_another_boolean_column"), true, false);
    }

    @Test
    public void t_a_boolean_column_is_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_is_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|$x.approved->in([true]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_is_in_a_list"), true, false);
    }

    @Test
    public void t_a_boolean_column_is_not_equal_to_a_comparison() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_is_not_equal_to_a_comparison.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved != ($x.rating > 2.0)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_is_not_equal_to_a_comparison"), true, false);
    }

    @Test
    public void t_a_boolean_column_is_not_equal_to_a_value() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_is_not_equal_to_a_value.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved != true))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_is_not_equal_to_a_value"), true, false);
    }

    @Test
    public void t_a_boolean_column_is_not_equal_to_another_boolean_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_is_not_equal_to_another_boolean_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved != $x.signedOff))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_is_not_equal_to_another_boolean_column"), true, false);
    }

    @Test
    public void t_a_boolean_column_that_can_be_missing_is_not_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_boolean_column_that_can_be_missing_is_not_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|!($x.approved->in([true])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_boolean_column_that_can_be_missing_is_not_in_a_list"), true, false);
    }

    @Test
    public void t_a_date_column_is_compared_with_a_datetime() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_date_column_is_compared_with_a_datetime.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.dueDate <= %2019-12-31T12:00:00))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_date_column_is_compared_with_a_datetime"), true, false);
    }

    @Test
    public void t_a_date_column_is_not_equal_to_a_date() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_date_column_is_not_equal_to_a_date.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.reviewedOn != %2019-12-31))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_date_column_is_not_equal_to_a_date"), true, false);
    }

    @Test
    public void t_a_date_column_that_can_be_missing_is_not_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_date_column_that_can_be_missing_is_not_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|!($x.reviewedOn->in([%2019-12-31])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_date_column_that_can_be_missing_is_not_in_a_list"), true, false);
    }

    @Test
    public void t_a_double_column_is_greater_than_an_expression_of_another() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_double_column_is_greater_than_an_expression_of_another.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.rating > ($x.targetRating * 1.5)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_double_column_is_greater_than_an_expression_of_another"), true, false);
    }

    @Test
    public void t_a_double_column_is_in_a_list_of_numbers() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_double_column_is_in_a_list_of_numbers.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|$x.rating->in([1.5, 4]))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_double_column_is_in_a_list_of_numbers"), true, false);
    }

    @Test
    public void t_a_double_column_is_not_equal_to_a_value() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_double_column_is_not_equal_to_a_value.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.targetRating != 1.5))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_double_column_is_not_equal_to_a_value"), true, false);
    }

    @Test
    public void t_a_double_column_that_can_be_missing_is_not_in_a_list() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/a_double_column_that_can_be_missing_is_not_in_a_list.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|!($x.targetRating->in([1.5, 3])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/a_double_column_that_can_be_missing_is_not_in_a_list"), true, false);
    }

    @Test
    public void t_either_of_two_boolean_columns_is_true() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/either_of_two_boolean_columns_is_true.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved || $x.signedOff))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/either_of_two_boolean_columns_is_true"), true, false);
    }

    @Test
    public void t_the_difference_between_a_date_column_and_a_date() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/the_difference_between_a_date_column_and_a_date.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, days: x|dateDiff($x.dueDate, %2024-06-15, DurationUnit.DAYS), weeks: x|dateDiff($x.dueDate, %2024-06-15, DurationUnit.WEEKS), months: x|dateDiff($x.dueDate, %2024-06-15, DurationUnit.MONTHS), years: x|dateDiff($x.dueDate, %2024-06-15, DurationUnit.YEARS)])->sort([ascending(~Id)])\n}\n", "orgchart/review/the_difference_between_a_date_column_and_a_date"), true, false);
    }

    @Test
    public void t_the_difference_between_two_date_columns() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/the_difference_between_two_date_columns.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, days: x|dateDiff($x.dueDate, $x.reviewedOn, DurationUnit.DAYS), weeks: x|dateDiff($x.dueDate, $x.reviewedOn, DurationUnit.WEEKS), months: x|dateDiff($x.dueDate, $x.reviewedOn, DurationUnit.MONTHS), years: x|dateDiff($x.dueDate, $x.reviewedOn, DurationUnit.YEARS)])->sort([ascending(~Id)])\n}\n", "orgchart/review/the_difference_between_two_date_columns"), true, false);
    }

    @Test
    public void t_two_boolean_columns_are_both_true() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/two_boolean_columns_are_both_true.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->filter(x|($x.approved && $x.signedOff))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/review/two_boolean_columns_are_both_true"), true, false);
    }

    @Test
    public void t_two_boolean_columns_compared_are_a_value_of_each_row() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/two_boolean_columns_compared_are_a_value_of_each_row.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, same: x|($x.approved == $x.signedOff)])->sort([ascending(~Id)])\n}\n", "orgchart/review/two_boolean_columns_compared_are_a_value_of_each_row"), true, false);
    }

    @Test
    public void t_two_date_columns_compared() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/two_date_columns_compared.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, lt: x|($x.dueDate < $x.reviewedOn), lte: x|($x.dueDate <= $x.reviewedOn), gt: x|($x.dueDate > $x.reviewedOn), gte: x|($x.dueDate >= $x.reviewedOn), eq: x|($x.dueDate == $x.reviewedOn), ne: x|($x.dueDate != $x.reviewedOn)])->sort([ascending(~Id)])\n}\n", "orgchart/review/two_date_columns_compared"), true, false);
    }

    @Test
    public void t_two_double_columns_compared() throws Exception {
        LegendHarness.assertRows("orgchart/expected/review/two_double_columns_compared.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Review.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Review.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, lt: x|($x.rating < $x.targetRating), lte: x|($x.rating <= $x.targetRating), gt: x|($x.rating > $x.targetRating), gte: x|($x.rating >= $x.targetRating), eq: x|($x.rating == $x.targetRating), ne: x|($x.rating != $x.targetRating)])->sort([ascending(~Id)])\n}\n", "orgchart/review/two_double_columns_compared"), true, false);
    }
}
