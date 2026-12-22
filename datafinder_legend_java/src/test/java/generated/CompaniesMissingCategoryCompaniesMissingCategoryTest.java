package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies_missing_category/companies_missing_category: do not edit.
public class CompaniesMissingCategoryCompaniesMissingCategoryTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies_missing_category");
    }

    @Test
    public void t_a_condition_is_a_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_condition_is_a_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[big: x|($x.id > 3), _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[big])\n}\n", "companies_missing_category/companies_missing_category/a_condition_is_a_column"), true, false);
    }

    @Test
    public void t_a_condition_next_to_a_plain_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_condition_next_to_a_plain_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, big: x|($x.id > 3)])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/a_condition_next_to_a_plain_column"), true, false);
    }

    @Test
    @Ignore("Pure's sort has no placement of the missing values (nulls first or last)")
    public void t_a_descending_sort_can_put_a_missing_value_first() {}

    @Test
    public void t_a_full_match_does_not_match_a_missing_name() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_full_match_does_not_match_a_missing_name.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->matches('.*'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/a_full_match_does_not_match_a_missing_name"), true, false);
    }

    @Test
    public void t_a_missing_value_sorts_first_when_ascending() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_missing_value_sorts_first_when_ascending.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, _s0: x|$x.category])->sort([ascending(~_s0), ascending(~Id)])->select(~[Id])\n}\n", "companies_missing_category/companies_missing_category/a_missing_value_sorts_first_when_ascending"), true, false);
    }

    @Test
    public void t_a_missing_value_sorts_last_when_descending() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_missing_value_sorts_last_when_descending.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, _s0: x|$x.category])->sort([descending(~_s0), ascending(~Id)])->select(~[Id])\n}\n", "companies_missing_category/companies_missing_category/a_missing_value_sorts_last_when_descending"), true, false);
    }

    @Test
    @Ignore("a regex search: Pure's matches needs the whole text to match, and it has no function that finds a pattern in a part of it")
    public void t_a_pattern_of_the_upper_case_of_a_name_does_not_match_a_missing_name() {}

    @Test
    public void t_a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, category: x|$x.category])->sort([ascending(~category), ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/a_sort_by_something_that_is_not_a_column_says_where_a_missing_value_goes"), true, false);
    }

    @Test
    public void t_a_sort_says_where_a_missing_value_goes_whatever_the_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/a_sort_says_where_a_missing_value_goes_whatever_the_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/a_sort_says_where_a_missing_value_goes_whatever_the_column"), true, false);
    }

    @Test
    public void t_all_and_any_leave_out_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/all_and_any_leave_out_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[_0: x|$x.category->in(['Technology', 'Finance']), _1: x|($x.category == 'Nothing'), _2: x|($x.category == 'Finance'), _3: x|($x.category == 'Technology')])->aggregate(~[all_known: x|$x._0 : y|$y->forAll(v|$v), any_nothing: x|$x._1 : y|$y->exists(v|$v), any_finance: x|$x._2 : y|$y->exists(v|$v), all_technology: x|$x._3 : y|$y->forAll(v|$v)])\n}\n", "companies_missing_category/companies_missing_category/all_and_any_leave_out_a_missing_value"), false, false);
    }

    @Test
    public void t_all_and_any_of_a_group_of_only_missing_values_are_the_identity() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/all_and_any_of_a_group_of_only_missing_values_are_the_identity.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|($x.category == 'Technology'), _2: x|($x.category == 'Finance'), _3: x|($x.id > 0)])->groupBy(~[Category], ~[all_technology: x|$x._1 : y|$y->forAll(v|$v), any_finance: x|$x._2 : y|$y->exists(v|$v), all_ids: x|$x._3 : y|$y->forAll(v|$v)])->sort([ascending(~Category)])\n}\n", "companies_missing_category/companies_missing_category/all_and_any_of_a_group_of_only_missing_values_are_the_identity"), true, false);
    }

    @Test
    public void t_all_and_any_of_no_rows_are_the_identity() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/all_and_any_of_no_rows_are_the_identity.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 99))->project(~[_0: x|($x.id > 0), _1: x|($x.id > 0)])->aggregate(~[all_ids: x|$x._0 : y|$y->forAll(v|$v), any_ids: x|$x._1 : y|$y->exists(v|$v)])\n}\n", "companies_missing_category/companies_missing_category/all_and_any_of_no_rows_are_the_identity"), false, false);
    }

    @Test
    @Ignore("Pure's sort has no placement of the missing values (nulls first or last)")
    public void t_an_ascending_sort_can_put_a_missing_value_last() {}

    @Test
    public void t_an_equality_and_an_inequality_of_a_missing_value_are_columns() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/an_equality_and_an_inequality_of_a_missing_value_are_columns.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, finance: x|($x.category == 'Finance'), 'not finance': x|($x.category != 'Finance')])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/an_equality_and_an_inequality_of_a_missing_value_are_columns"), true, false);
    }

    @Test
    public void t_equal_between_two_columns_matches_two_missing_values() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/equal_between_two_columns_matches_two_missing_values.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == $x.name))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/equal_between_two_columns_matches_two_missing_values"), true, false);
    }

    @Test
    public void t_equal_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/equal_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Finance'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/equal_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_every_kind_of_condition_on_a_missing_value_is_false_as_a_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/every_kind_of_condition_on_a_missing_value_is_false_as_a_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, longer: x|($x.category->length() > 7), function: x|($x.category->toUpper() == 'FINANCE'), in: x|$x.category->in(['Finance']), like: x|$x.category->contains('Tech'), not: x|!(($x.category == 'Finance'))])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/every_kind_of_condition_on_a_missing_value_is_false_as_a_column"), true, false);
    }

    @Test
    public void t_greater_than_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/greater_than_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->length() > 7))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/greater_than_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_greater_than_or_equal_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/greater_than_or_equal_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->length() >= 7))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/greater_than_or_equal_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_is_in_and_is_none_are_columns() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_in_and_is_none_are_columns.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, low: x|$x.id->in([1, 2]), 'no category': x|$x.category->isEmpty()])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_in_and_is_none_are_columns"), true, false);
    }

    @Test
    public void t_is_in_combined_with_is_not_in_of_another_column() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_in_combined_with_is_not_in_of_another_column.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->in(['Technology', 'Finance']) && !($x.id->in([1]))))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_in_combined_with_is_not_in_of_another_column"), true, false);
    }

    @Test
    public void t_is_in_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_in_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.category->in(['Finance', 'Technology']))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_in_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_is_none_filters_the_rows_with_no_category() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_none_filters_the_rows_with_no_category.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.category->isEmpty())->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_none_filters_the_rows_with_no_category"), true, false);
    }

    @Test
    public void t_is_none_of_two_columns_combined_with_and() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_none_of_two_columns_combined_with_and.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->isEmpty() && $x.category->isEmpty()))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_none_of_two_columns_combined_with_and"), true, false);
    }

    @Test
    public void t_is_not_in_a_list_of_two_matches_only_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_not_in_a_list_of_two_matches_only_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.category->in(['Finance', 'Technology'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_not_in_a_list_of_two_matches_only_a_missing_value"), true, false);
    }

    @Test
    public void t_is_not_in_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_not_in_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.category->in(['Finance'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_not_in_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_is_not_in_of_a_nullable_column_under_an_and_keeps_its_brackets() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_not_in_of_a_nullable_column_under_an_and_keeps_its_brackets.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.id > 3) && !($x.category->in(['Technology']))))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_not_in_of_a_nullable_column_under_an_and_keeps_its_brackets"), true, false);
    }

    @Test
    public void t_is_not_in_on_a_function_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_not_in_on_a_function_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.category->toUpper()->in(['FINANCE'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_not_in_on_a_function_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_is_not_none_filters_the_rows_with_a_category_and_shows_it() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/is_not_none_filters_the_rows_with_a_category_and_shows_it.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.category->isNotEmpty())->project(~[Id: x|$x.id, Category: x|$x.category])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/is_not_none_filters_the_rows_with_a_category_and_shows_it"), true, false);
    }

    @Test
    public void t_less_than_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/less_than_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->length() < 8))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/less_than_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_less_than_or_equal_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/less_than_or_equal_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->length() <= 10))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/less_than_or_equal_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_like_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/like_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.category->startsWith('Tech'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/like_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_ne_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/ne_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category != 'Technology'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/ne_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_between_two_columns_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_between_two_columns_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category != $x.name))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_between_two_columns_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_in_a_having_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_in_a_having_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~[total: x|$x._1 : y|$y->sum()])->filter(x|($x.Category != 'Finance'))->sort([ascending(~total)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_in_a_having_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category != 'Finance'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_on_a_column_of_a_result_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_on_a_column_of_a_result_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, category: x|$x.category])->filter(r|($r.category != 'Finance'))->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_on_a_column_of_a_result_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_on_a_function_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_on_a_function_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->toUpper() != 'FINANCE'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_on_a_function_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_on_a_primary_key_also_has_the_null_alternative() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_on_a_primary_key_also_has_the_null_alternative.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id != 1))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_on_a_primary_key_also_has_the_null_alternative"), true, false);
    }

    @Test
    public void t_not_equal_on_a_required_property_also_has_the_null_alternative() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_on_a_required_property_also_has_the_null_alternative.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name != 'Acme Corp'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_on_a_required_property_also_has_the_null_alternative"), true, false);
    }

    @Test
    public void t_not_equal_on_an_expression_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_on_an_expression_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->length() != 7))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_on_an_expression_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_equal_with_another_condition() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_equal_with_another_condition.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.category != 'Finance') && ($x.id < 3)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_equal_with_another_condition"), true, false);
    }

    @Test
    public void t_not_over_a_full_match_does_not_match_a_missing_name() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_a_full_match_does_not_match_a_missing_name.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->matches('.*Corp')))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_a_full_match_does_not_match_a_missing_name"), true, false);
    }

    @Test
    public void t_not_over_a_not_equal_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_a_not_equal_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(($x.category != 'Finance')))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_a_not_equal_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_a_not_equal_of_two_columns_matches_two_missing_values() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_a_not_equal_of_two_columns_matches_two_missing_values.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(($x.category != $x.name)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_a_not_equal_of_two_columns_matches_two_missing_values"), true, false);
    }

    @Test
    @Ignore("a regex search: Pure's matches needs the whole text to match, and it has no function that finds a pattern in a part of it")
    public void t_not_over_a_pattern_does_not_match_a_missing_name() {}

    @Test
    public void t_not_over_a_pattern_inside_an_or_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_a_pattern_inside_an_or_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(!($x.name->contains('Corp')) || ($x.id == 5)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_a_pattern_inside_an_or_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_an_and_is_pushed_in_to_each_side() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_an_and_is_pushed_in_to_each_side.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!((($x.category == 'Finance') && ($x.id < 5))))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_an_and_is_pushed_in_to_each_side"), true, false);
    }

    @Test
    public void t_not_over_an_equality_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_an_equality_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(($x.category == 'Finance')))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_an_equality_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_an_equality_of_two_columns_does_not_match_two_missing_values() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_an_equality_of_two_columns_does_not_match_two_missing_values.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(($x.category == $x.name)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_an_equality_of_two_columns_does_not_match_two_missing_values"), true, false);
    }

    @Test
    public void t_not_over_an_ordering_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_an_ordering_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(($x.category->length() < 8)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_an_ordering_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(($x.category->length() > $x.name->length())))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_an_ordering_of_two_expressions_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_is_in_matches_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_is_in_matches_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.category->in(['Finance'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_is_in_matches_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_is_not_in_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_is_not_in_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!(!($x.category->in(['Finance']))))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_is_not_in_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_not_over_like_does_not_match_a_missing_name() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_like_does_not_match_a_missing_name.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->contains('Corp')))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_like_does_not_match_a_missing_name"), true, false);
    }

    @Test
    public void t_not_over_like_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/not_over_like_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.category->startsWith('Tech')))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/not_over_like_does_not_match_a_missing_value"), true, false);
    }

    @Test
    public void t_ordering_two_expressions_does_not_match_a_missing_value() throws Exception {
        LegendHarness.assertRows("companies_missing_category/expected/companies_missing_category/ordering_two_expressions_does_not_match_a_missing_value.csv", LegendHarness.run("companies_missing_category/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category->length() < $x.name->length()))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_missing_category/companies_missing_category/ordering_two_expressions_does_not_match_a_missing_value"), true, false);
    }
}
