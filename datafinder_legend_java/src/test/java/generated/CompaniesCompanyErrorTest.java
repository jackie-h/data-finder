package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies/company_error: do not edit.
public class CompaniesCompanyErrorTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies");
    }

    @Test
    public void t_a_column_of_a_result_that_is_not_there() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->select(~[nope])\n}\n", "value", "No column \"nope\" in this result: its columns are \"name\"");
    }

    @Test
    public void t_a_constant_that_is_a_list() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[x: x|[1]])\n}\n", "type", "A constant column holds a boolean, number, text, date, datetime or interval");
    }

    @Test
    public void t_a_constant_that_is_infinite_is_refused() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, x: x|('-Infinity'->parseFloat())])\n}\n", "value", "A number in a query must be finite, not NaN or infinity");
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_a_count_in_a_filter() {}

    @Test
    public void t_a_date_given_to_a_class_with_no_milestoning() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all(%2024-01-02)->project(~[Id: x|$x.id])\n}\n", "type", "The columns of a query must be given as a list: dates come first only for a class with milestoning");
    }

    @Test
    public void t_a_default_for_a_missing_value_that_is_a_date() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Fill Null Name': x|if($x.name->isEmpty(), |%2020-01-01, |$x.name)])\n}\n", "type", "A default for a missing value must be text, a number or a boolean");
    }

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_distinct_view() {}

    @Test
    public void t_a_function_of_text_joined_with_a_number() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|($x.name->toUpper() + 1)])\n}\n", "type", "Joining needs text on each side, but one side is of type whole number");
    }

    @Test
    public void t_a_group_by_key_that_is_an_expression_with_no_name() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->extend(~'Upper name': r|$r.name->toUpper())->groupBy(~['Upper name'], ~[])\n}\n", "value", "A group_by key is a column, or an expression named with alias(), such as the year of a date named \"year\"");
    }

    @Test
    public void t_a_group_by_of_functions_and_attributes() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->groupBy(~[id, Name], ~[])\n}\n", "type", "group_by takes finder attributes, or functions of a row, not both");
    }

    @Test
    public void t_a_having_after_a_limit() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Sum Id': x|$x._1 : y|$y->sum()])->limit(1)->filter(x|($x.'Sum Id' > 1))\n}\n", "value", "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step");
    }

    @Test
    public void t_a_having_after_an_offset() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Sum Id': x|$x._1 : y|$y->sum()])->drop(1)->filter(x|($x.'Sum Id' > 1))\n}\n", "value", "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step");
    }

    @Test
    public void t_a_having_after_an_order() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Sum Id': x|$x._1 : y|$y->sum()])->sort([ascending(~Category)])->filter(x|($x.'Sum Id' > 1))\n}\n", "value", "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step");
    }

    @Test
    public void t_a_having_after_distinct() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~['Sum Id': x|$x._1 : y|$y->sum()])->distinct()->filter(x|($x.'Sum Id' > 1))\n}\n", "value", "A having applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the having first, or group the rows after them in a separate step");
    }

    @Test
    public void t_a_join_condition_that_is_not_a_comparison() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->join(spec::Company.all()->project(~[other: x|$x.id]), JoinKind.INNER, {a, b|5})\n}\n", "type", "A join condition gives a comparison, such as a.key == b.key (combine comparisons with & and |, each in brackets)");
    }

    @Test
    public void t_a_join_condition_that_is_not_a_function() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->join(spec::Company.all()->project(~[other: x|$x.id]), JoinKind.INNER, {a, b|5})\n}\n", "type", "A join condition is a function of a row of each result, which gives a comparison of their columns");
    }

    @Test
    public void t_a_join_of_results_with_a_column_of_the_same_name() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->join(spec::Company.all()->project(~[Id: x|$x.id, Category: x|$x.category]), JoinKind.INNER, {a, b|($a.id == $b.id)})\n}\n", "value", "A join needs the columns of its two sides named differently, but ['id'] are on both: name them with alias(), or extend() then select()");
    }

    @Test
    public void t_a_join_that_is_not_one_of_the_kinds() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->join(spec::Company.all()->project(~[other: x|$x.id]), JoinKind.CROSS, {a, b|($a.id == $b.other)})\n}\n", "value", "A join is one of ['inner', 'left', 'right', 'full'], not 'cross'");
    }

    @Test
    public void t_a_negative_limit() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->limit(-1)\n}\n", "value", "A limit cannot be negative");
    }

    @Test
    public void t_a_negative_offset() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Id)])->drop(-1)\n}\n", "value", "An offset cannot be negative");
    }

    @Test
    public void t_a_number_column_compared_with_a_text_column() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == $x.name))->project(~[Id: x|$x.id])\n}\n", "type", "A comparison needs the same type on each side, but one side is number and the other is text");
    }

    @Test
    public void t_a_number_compared_with_text() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 'x'))->project(~[Id: x|$x.id])\n}\n", "type", "A comparison needs the same type on each side, but one side is number and the other is text");
    }

    @Test
    public void t_a_number_ordered_against_a_text_column() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < $x.name))->project(~[Id: x|$x.id])\n}\n", "type", "A comparison needs the same type on each side, but one side is number and the other is text");
    }

    @Test
    public void t_a_number_plus_a_boolean() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|($x.id + true)])\n}\n", "type", "Arithmetic needs a number on each side, but one side is of type boolean");
    }

    @Test
    public void t_a_number_plus_text() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|($x.id + 'x')])\n}\n", "type", "Arithmetic needs a number on each side, but one side is of type text");
    }

    @Test
    public void t_a_number_that_is_infinite_is_refused() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|($x.id + 'Infinity'->parseFloat())])\n}\n", "value", "A number in a query must be finite, not NaN or infinity");
    }

    @Test
    public void t_a_number_that_is_not_a_number_is_refused() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|($x.id + 'NaN'->parseFloat())])\n}\n", "value", "A number in a query must be finite, not NaN or infinity");
    }

    @Test
    public void t_a_percentile_above_1() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Percentile Id': x|$x._0 : y|$y->percentile(1.5, true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 1.5 was given");
    }

    @Test
    public void t_a_percentile_below_0() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Percentile Id': x|$x._0 : y|$y->percentile((-0.1), true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but -0.1 was given");
    }

    @Test
    public void t_a_percentile_in_a_window() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[])->extend(over(), ~'Percentile Id': {p, w, r|$r.'Percentile Id'} : y|$y->percentile(0.5, true, true))\n}\n", "value", "A percentile is worked out over a group of rows, so it cannot be given a window");
    }

    @Test
    public void t_a_percentile_of_95() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Percentile Id': x|$x._0 : y|$y->percentile(95, true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 95 was given");
    }

    @Test
    public void t_a_percentile_of_a_boolean() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Percentile Id': x|$x._0 : y|$y->percentile(true, true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but a value of type boolean was given");
    }

    @Test
    public void t_a_percentile_of_nan() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Percentile Id': x|$x._0 : y|$y->percentile('NaN'->parseFloat(), true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but nan was given");
    }

    @Test
    public void t_a_percentile_of_text() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Percentile Id': x|$x._0 : y|$y->percentile('0.5', true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but a value of type text was given");
    }

    @Test
    public void t_a_quantile_method_hazen() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(0.5, true, false)])\n}\n", "value", "A quantile method must be \"linear\" (interpolates between the two values either side) or \"inverted_cdf\" (a value that is in the data), but \"hazen\" was given: other methods cannot be written in SQL");
    }

    @Test
    public void t_a_quantile_method_higher() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(0.5, true, false)])\n}\n", "value", "A quantile method must be \"linear\" (interpolates between the two values either side) or \"inverted_cdf\" (a value that is in the data), but \"higher\" was given: other methods cannot be written in SQL");
    }

    @Test
    public void t_a_quantile_method_lower() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(0.5, true, false)])\n}\n", "value", "A quantile method must be \"linear\" (interpolates between the two values either side) or \"inverted_cdf\" (a value that is in the data), but \"lower\" was given: other methods cannot be written in SQL");
    }

    @Test
    public void t_a_quantile_method_median_unbiased() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(0.5, true, false)])\n}\n", "value", "A quantile method must be \"linear\" (interpolates between the two values either side) or \"inverted_cdf\" (a value that is in the data), but \"median_unbiased\" was given: other methods cannot be written in SQL");
    }

    @Test
    public void t_a_quantile_method_midpoint() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(0.5, true, false)])\n}\n", "value", "A quantile method must be \"linear\" (interpolates between the two values either side) or \"inverted_cdf\" (a value that is in the data), but \"midpoint\" was given: other methods cannot be written in SQL");
    }

    @Test
    public void t_a_quantile_method_that_is_not_linear_or_inverted_cdf() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(0.5, true, false)])\n}\n", "value", "A quantile method must be \"linear\" (interpolates between the two values either side) or \"inverted_cdf\" (a value that is in the data), but \"nearest\" was given: other methods cannot be written in SQL");
    }

    @Test
    public void t_a_quantile_of_50() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Quantile Id': x|$x._0 : y|$y->percentile(50, true, true)])\n}\n", "value", "A percentile must be a fraction from 0 to 1 (0.5 is the median, 0.95 is the 95th percentile), but 50 was given");
    }

    @Test
    public void t_a_query_that_selects_nothing() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[])\n}\n", "value", "A query must select at least one column");
    }

    @Test
    @Ignore("a rank with a direction of its own: Legend's window is ordered by its order")
    public void t_a_rank_with_a_direction_and_an_order() {}

    @Test
    public void t_a_slice_that_ends_before_it_starts() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->slice(5, 2)\n}\n", "value", "A slice must start at 0 or later and stop at or after its start");
    }

    @Test
    public void t_a_standard_deviation_with_ddof_2() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Std Id': x|$x._0 : y|$y->stdDevPopulation()])\n}\n", "value", "The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but 2 was given");
    }

    @Test
    public void t_a_value_to_compare_with_that_is_a_list() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->toUpper() == [1]))->project(~[Id: x|$x.id])\n}\n", "type", "A value to compare with must be a boolean, number, text, date, datetime or interval");
    }

    @Test
    public void t_a_variance_with_ddof_below_0() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Var Id': x|$x._0 : y|$y->variancePopulation()])\n}\n", "value", "The degrees of freedom adjustment (ddof) must be 0 for a population or 1 for a sample, but -1 was given");
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_a_vector_of_the_wrong_length() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_a_vector_with_a_number_that_is_not_a_number() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_a_vector_with_an_infinite_number() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_a_vector_with_no_numbers() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_of_a_union() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_filter_on_its_groups() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_limit() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_name_of_a_statement() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_name_that_is_not_an_identifier() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_schema_that_is_not_an_identifier() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_an_offset() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_an_order() {}

    @Test
    public void t_an_aggregate_column_named_as_its_key() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->groupBy(~[id], ~[id: r|$r.name : y|$y->count()])\n}\n", "value", "The column 'id' is named twice in this aggregate");
    }

    @Test
    public void t_an_aggregate_column_that_is_not_an_aggregate() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->aggregate(~[total: r|$r.id : y|$y])\n}\n", "type", "The column 'total' is not an aggregate of the rows of a group (sum, count, average, min, max, ...), so it has no one value for the group");
    }

    @Test
    @Ignore("an aggregate inside an expression that no reduce can say")
    public void t_an_aggregate_in_a_filter() {}

    @Test
    public void t_an_aggregate_in_a_group_by() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.id])->aggregate(~['Sum Id': x|$x._0 : y|$y->sum()])\n}\n", "value", "A group by must be of columns, not of an aggregate: group by the column, and filter by the aggregate with a having condition");
    }

    @Test
    public void t_an_aggregate_of_no_columns() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->aggregate(~[])\n}\n", "value", "An aggregate needs at least one column, each an aggregate of the rows of a group (sum, count, average, min, max, ...)");
    }

    @Test
    public void t_an_exists_of_a_condition_that_is_not_a_comparison() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->filter(r|spec::Company.all()->project(~[other: x|$x.id])->exists(s|5))\n}\n", "type", "The condition of an exists gives a comparison, such as o.key == r.key (combine comparisons with & and |, each in brackets)");
    }

    @Test
    public void t_an_exists_of_a_condition_that_is_not_a_function() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->filter(r|spec::Company.all()->project(~[other: x|$x.id])->exists(5))\n}\n", "type", "The condition of an exists is a function of a row of the other result, which gives a comparison with a column of the row being filtered");
    }

    @Test
    public void t_an_order_by_a_column_the_result_does_not_show_after_a_limit() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->limit(3)->sort([ascending(~Name)])\n}\n", "value", "The rows after a limit or an offset are ordered by the columns of the result: ['id'] (result[\"name\"].ascending())");
    }

    @Test
    public void t_concatenate_of_results_with_different_columns() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->concatenate(spec::Company.all()->project(~[Id: x|$x.id]))->distinct()\n}\n", "value", "The results being concatenated need the same columns, but one has \"name\" and the other has \"id\"");
    }

    @Test
    public void t_group_by_after_distinct() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->distinct()->groupBy(~[Category], ~[])\n}\n", "value", "A group by applies to the rows a finder reads, so it must come before distinct, order, offset and limit: put the group by first, or group the rows after them in a separate step");
    }

    @Test
    public void t_is_in_of_a_number_and_text() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, 'a']))->project(~[Id: x|$x.id])\n}\n", "type", "A list of values to test against must be of the type tested, but the value is number and one in the list is text");
    }

    @Test
    public void t_is_in_of_no_values() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([]))->project(~[Id: x|$x.id])\n}\n", "value", "A list of values to test against must have at least one value");
    }

    @Test
    public void t_is_in_with_a_missing_value() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([1, []]))->project(~[Id: x|$x.id])\n}\n", "type", "A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: test for a missing value with a null check instead");
    }

    @Test
    public void t_is_not_in_of_no_values() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.id->in([])))->project(~[Id: x|$x.id])\n}\n", "value", "A list of values to test against must have at least one value");
    }

    @Test
    public void t_is_not_in_with_a_missing_value() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.id->in([[], 2])))->project(~[Id: x|$x.id])\n}\n", "type", "A list of values to test against cannot contain a missing value, because a comparison with a missing value is never true: test for a missing value with a null check instead");
    }

    @Test
    @Ignore("vector search (nearest): Legend has no vector type or distance functions, so it is left with the embedding specs")
    public void t_nearest_of_a_column_that_is_not_a_distance() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_of_no_rows() {}

    @Test
    public void t_select_of_a_column_named_twice() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Name_2: x|$x.name])->select(~[name])\n}\n", "value", "Each column of a result needs its own name, but \"name\" is used more than once: rename them with an alias");
    }

    @Test
    public void t_select_of_a_column_that_is_not_there() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->select(~[nope])\n}\n", "value", "No column \"nope\" in this result: its columns are \"name\"");
    }

    @Test
    public void t_text_compared_with_a_number() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 1))->project(~[Id: x|$x.id])\n}\n", "type", "A comparison needs the same type on each side, but one side is text and the other is number");
    }

    @Test
    public void t_text_cut_at_a_single_position() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Substring Name': x|$x.name->substring(1, 2)])\n}\n", "type", "Text can be cut only with a range of characters, not a single position");
    }

    @Test
    public void t_text_cut_from_a_negative_start_to_a_stop() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Substring Name': x|$x.name->substring(-3, 5)])\n}\n", "value", "Text cannot be cut from -3 to 5: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop");
    }

    @Test
    public void t_text_cut_to_a_negative_stop() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Substring Name': x|$x.name->substring(0, -1)])\n}\n", "value", "Text cannot be cut from the start to -1: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop");
    }

    @Test
    public void t_text_cut_to_a_stop_before_the_start() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Substring Name': x|$x.name->substring(3, 1)])\n}\n", "value", "Text cannot be cut from 3 to 1: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop");
    }

    @Test
    public void t_text_cut_to_the_position_it_starts_at() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Substring Name': x|$x.name->substring(3, 3)])\n}\n", "value", "Text cannot be cut from 3 to 3: a range needs a start of 0 or more with a stop after it, a start with no stop, a stop of 0 or more with no start, or a negative start with no stop");
    }

    @Test
    @Ignore("a cut of text with a step: Pure's substring has none")
    public void t_text_cut_with_a_step_of_2() {}

    @Test
    @Ignore("a cut of text with a step: Pure's substring has none")
    public void t_text_cut_with_a_step_of_minus_2() {}

    @Test
    public void t_text_joined_with_a_number() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|($x.name + 1)])\n}\n", "type", "Joining needs text on each side, but one side is of type whole number");
    }

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_two_columns_of_a_view_with_the_same_name() {}

    @Test
    public void t_when_of_a_column_that_is_not_a_condition() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if($x.id, |1, |2)])\n}\n", "type", "A condition must be a comparison, a null check, a membership test, an exists test, a boolean column, or an and/or combination of those");
    }

    @Test
    public void t_when_with_a_branch_that_is_a_list() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id > 1), |[1], |2)])\n}\n", "type", "A branch of a conditional must be a column, an expression or a value, not a list");
    }

    @Test
    public void t_when_with_a_date_and_a_number() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id > 1), |%2020-01-01, |1)])\n}\n", "type", "The branches of a conditional must all give the same type, but they give date or datetime and number");
    }

    @Test
    public void t_when_with_a_later_branch_of_another_type() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id > 1), |1, |if(($x.id > 3), |'a', |2))])\n}\n", "type", "The branches of a conditional must all give the same type, but they give number and text");
    }

    @Test
    public void t_when_with_branches_of_a_number_and_text() throws Exception {
        LegendHarness.assertError("companies/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id > 1), |1, |'a')])\n}\n", "type", "The branches of a conditional must all give the same type, but they give number and text");
    }
}
