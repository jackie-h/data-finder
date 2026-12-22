package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies_scalar/companies_string_scalar: do not edit.
public class CompaniesScalarCompaniesStringScalarTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies_scalar");
    }

    @Test
    public void t_a_case_with_no_otherwise_is_missing_where_none_holds() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_case_with_no_otherwise_is_missing_where_none_holds.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, big: x|if(($x.id > 13), |1, |[])])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_case_with_no_otherwise_is_missing_where_none_holds"), true, false);
    }

    @Test
    public void t_a_column_beside_an_arithmetic_of_aggregates_is_grouped() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_column_beside_an_arithmetic_of_aggregates_is_grouped.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([9, 10, 11, 12]))->project(~[Category: x|$x.category, _1: x|$x.id])->groupBy(~[Category], ~[mean: x|$x._1 : y|($y->sum() / $y->count())])->sort([ascending(~Category)])\n}\n", "companies_scalar/companies_string_scalar/a_column_beside_an_arithmetic_of_aggregates_is_grouped"), true, false);
    }

    @Test
    public void t_a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id > 1))->project(~[Id: x|$x.id, nested: x|(($x.name + '-') + ($x.category + '-'))])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_concatenation_of_two_concatenations_is_flat_and_missing_if_a_part_is"), true, false);
    }

    @Test
    public void t_a_concatenation_with_a_quote_in_a_part() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_concatenation_with_a_quote_in_a_part.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id > 1))->project(~[Id: x|$x.id, with_a_quote: x|($x.name + 'it\\'s')])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_concatenation_with_a_quote_in_a_part"), true, false);
    }

    @Test
    public void t_a_function_of_a_column_is_compared_with_a_value_with_a_quote() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_function_of_a_column_is_compared_with_a_value_with_a_quote.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->toUpper() == 'O\\'BRIEN LTD'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_function_of_a_column_is_compared_with_a_value_with_a_quote"), true, false);
    }

    @Test
    public void t_a_missing_category_is_filled_with_a_text_with_a_quote() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_missing_category_is_filled_with_a_text_with_a_quote.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, category_or_default: x|if($x.category->isEmpty(), |'it\\'s', |$x.category)])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_missing_category_is_filled_with_a_text_with_a_quote"), true, false);
    }

    @Test
    public void t_a_name_with_a_quote_is_equal_to_the_text_with_the_quote() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_name_with_a_quote_is_equal_to_the_text_with_the_quote.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'O\\'Brien Ltd'))->project(~[Id: x|$x.id, Name: x|$x.name])\n}\n", "companies_scalar/companies_string_scalar/a_name_with_a_quote_is_equal_to_the_text_with_the_quote"), false, false);
    }

    @Test
    public void t_a_quote_in_a_text_constant() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_quote_in_a_text_constant.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[Id: x|$x.id, quoted: x|'it\\'s', a_quote: x|'\\'', Constant: x|'it\\'s'])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_quote_in_a_text_constant"), true, false);
    }

    @Test
    public void t_a_result_of_no_characters_is_the_empty_string() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_result_of_no_characters_is_the_empty_string.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([4, 6]))->project(~[Id: x|$x.id, right_of_zero: x|$x.name->substring($x.name->length() - 0), right_of_a_short_name: x|$x.name->substring($x.name->length() - 4), repeat_zero_times: x|$x.category->repeatString(0), repeat_a_negative_number_of_times: x|$x.category->repeatString((-1)), slice_past_the_end: x|$x.name->substring(5, $x.name->length())])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_result_of_no_characters_is_the_empty_string"), true, false);
    }

    @Test
    public void t_a_text_with_a_quote_is_a_value_of_a_condition() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_text_with_a_quote_is_a_value_of_a_condition.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([4, 8]))->project(~[Id: x|$x.id, which: x|if(($x.category == 'it\\'s'), |'it\\'s', |'don\\'t')])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/a_text_with_a_quote_is_a_value_of_a_condition"), true, false);
    }

    @Test
    public void t_a_value_that_looks_like_an_injection_matches_no_row() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/a_value_that_looks_like_an_injection_matches_no_row.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'x\\' OR \\'1\\'=\\'1'))->project(~[Id: x|$x.id, Name: x|$x.name])\n}\n", "companies_scalar/companies_string_scalar/a_value_that_looks_like_an_injection_matches_no_row"), false, false);
    }

    @Test
    public void t_an_alias_does_not_rename_the_column_shown_beside_it() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/an_alias_does_not_rename_the_column_shown_beside_it.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id < 3))->project(~[key: x|$x.id, Id: x|$x.id])->sort([ascending(~key)])\n}\n", "companies_scalar/companies_string_scalar/an_alias_does_not_rename_the_column_shown_beside_it"), true, false);
    }

    @Test
    public void t_an_argument_is_kept_at_each_step_of_a_chain() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/an_argument_is_kept_at_each_step_of_a_chain.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([2, 3]))->project(~[Id: x|$x.id, lower_then_left: x|$x.name->toLower()->substring(0, 4), substring_then_upper: x|$x.name->substring(1, 3)->toUpper()])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/an_argument_is_kept_at_each_step_of_a_chain"), true, false);
    }

    @Test
    public void t_an_equality_or_a_negated_pattern() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/an_equality_or_a_negated_pattern.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.name == 'ab') || !($x.name->contains('b'))))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/an_equality_or_a_negated_pattern"), true, false);
    }

    @Test
    public void t_contains_a_backslash_matches_the_backslash() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_a_backslash_matches_the_backslash.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('\\\\slash'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_a_backslash_matches_the_backslash"), true, false);
    }

    @Test
    public void t_contains_a_percent_matches_the_percent_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_a_percent_matches_the_percent_and_not_a_wildcard.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('50%'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_a_percent_matches_the_percent_and_not_a_wildcard"), true, false);
    }

    @Test
    public void t_contains_a_plain_value_has_no_escape_clause() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_a_plain_value_has_no_escape_clause.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('lai'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_a_plain_value_has_no_escape_clause"), true, false);
    }

    @Test
    public void t_contains_an_escape_character_with_nothing_after_it() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_an_escape_character_with_nothing_after_it.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('trailing!'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_an_escape_character_with_nothing_after_it"), true, false);
    }

    @Test
    public void t_contains_an_underscore_matches_the_underscore_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_an_underscore_matches_the_underscore_and_not_a_wildcard.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('a_b'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_an_underscore_matches_the_underscore_and_not_a_wildcard"), true, false);
    }

    @Test
    public void t_contains_starts_with_and_ends_with_of_text_with_a_quote() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_starts_with_and_ends_with_of_text_with_a_quote.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([4, 8]))->project(~[Id: x|$x.id, contains: x|$x.name->contains('\\'Br'), starts_with: x|$x.name->startsWith('O\\''), ends_with: x|$x.category->endsWith('t\\'s')])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_starts_with_and_ends_with_of_text_with_a_quote"), true, false);
    }

    @Test
    public void t_contains_the_escape_character_matches_the_character() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/contains_the_escape_character_matches_the_character.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('w!'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/contains_the_escape_character_matches_the_character"), true, false);
    }

    @Test
    public void t_ends_with_a_percent_after_a_backslash() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/ends_with_a_percent_after_a_backslash.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->endsWith('\\\\slash%'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/ends_with_a_percent_after_a_backslash"), true, false);
    }

    @Test
    public void t_ends_with_a_percent_matches_the_percent_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/ends_with_a_percent_matches_the_percent_and_not_a_wildcard.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.category == 'Percent') && $x.name->endsWith('0%')))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/ends_with_a_percent_matches_the_percent_and_not_a_wildcard"), true, false);
    }

    @Test
    public void t_ends_with_an_escape_character_with_nothing_after_it() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/ends_with_an_escape_character_with_nothing_after_it.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->endsWith('ng!'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/ends_with_an_escape_character_with_nothing_after_it"), true, false);
    }

    @Test
    public void t_expression_is_in() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/expression_is_in.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->substring(0, 4)->in(['beta', 'Hell']))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/expression_is_in"), true, false);
    }

    @Test
    public void t_expression_is_not_in() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/expression_is_not_in.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->substring(0, 4)->in(['beta', 'Hell'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/expression_is_not_in"), true, false);
    }

    @Test
    @Ignore("a having on an aggregate that the result does not give")
    public void t_having_accumulates_over_calls() {}

    @Test
    public void t_is_in_a_list_with_a_quote() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/is_in_a_list_with_a_quote.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->in(['O\\'Brien Ltd', 'x']) && $x.category->in(['it\\'s', 'Ab'])))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/is_in_a_list_with_a_quote"), true, false);
    }

    @Test
    public void t_join_with_a_separator_that_has_quotes() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/join_with_a_separator_that_has_quotes.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([4, 8]))->project(~[_0: x|$x.name, _o0: x|$x.id])->sort([ascending(~_o0)])->aggregate(~[names: x|$x._0 : y|$y->joinStrings('\\', \\'')])\n}\n", "companies_scalar/companies_string_scalar/join_with_a_separator_that_has_quotes"), false, false);
    }

    @Test
    public void t_left_four() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/left_four.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Left Name': x|$x.name->substring(0, 4)])\n}\n", "companies_scalar/companies_string_scalar/left_four"), false, false);
    }

    @Test
    public void t_length() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/length.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Length Name': x|$x.name->length()])\n}\n", "companies_scalar/companies_string_scalar/length"), false, false);
    }

    @Test
    public void t_length_of_a_non_ascii_name_counts_characters() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/length_of_a_non_ascii_name_counts_characters.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([6, 7]))->project(~[Id: x|$x.id, 'Length Name': x|$x.name->length()])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/length_of_a_non_ascii_name_counts_characters"), true, false);
    }

    @Test
    public void t_lower() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/lower.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 3))->project(~['Lower Name': x|$x.name->toLower()])\n}\n", "companies_scalar/companies_string_scalar/lower"), false, false);
    }

    @Test
    public void t_lstrip() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/lstrip.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~['Lstrip Name': x|$x.name->ltrim()])\n}\n", "companies_scalar/companies_string_scalar/lstrip"), false, false);
    }

    @Test
    public void t_lstrip_and_rstrip_of_a_missing_name_and_one_with_no_spaces() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/lstrip_and_rstrip_of_a_missing_name_and_one_with_no_spaces.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([2, 5, 7]))->project(~[Id: x|$x.id, lstrip: x|$x.name->ltrim(), rstrip: x|$x.name->rtrim()])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/lstrip_and_rstrip_of_a_missing_name_and_one_with_no_spaces"), true, false);
    }

    @Test
    public void t_mul_operator() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/mul_operator.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Repeat Name': x|($x.name * 2)])\n}\n", "companies_scalar/companies_string_scalar/mul_operator"), false, false);
    }

    @Test
    public void t_not_contains_a_percent_leaves_out_only_the_names_with_a_percent() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/not_contains_a_percent_leaves_out_only_the_names_with_a_percent.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->contains('50%')))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/not_contains_a_percent_leaves_out_only_the_names_with_a_percent"), true, false);
    }

    @Test
    public void t_not_contains_an_underscore_and_not_ends_with_the_escape_character() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/not_contains_an_underscore_and_not_ends_with_the_escape_character.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(!($x.name->contains('a_b')) && !($x.name->endsWith('!'))))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/not_contains_an_underscore_and_not_ends_with_the_escape_character"), true, false);
    }

    @Test
    public void t_repeat_once_is_the_value() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/repeat_once_is_the_value.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([3, 5, 6]))->project(~[Id: x|$x.id, 'Repeat Category': x|$x.category->repeatString(1)])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/repeat_once_is_the_value"), true, false);
    }

    @Test
    public void t_repeat_three_times_over_every_category() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/repeat_three_times_over_every_category.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, 'Repeat Category': x|$x.category->repeatString(3)])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/repeat_three_times_over_every_category"), true, false);
    }

    @Test
    public void t_repeat_twice() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/repeat_twice.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~['Repeat Category': x|$x.category->repeatString(2)])\n}\n", "companies_scalar/companies_string_scalar/repeat_twice"), false, false);
    }

    @Test
    public void t_replace() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/replace.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Replace Name': x|$x.name->replace('corp', 'inc')])\n}\n", "companies_scalar/companies_string_scalar/replace"), false, false);
    }

    @Test
    public void t_replace_a_quote_with_two_quotes_and_with_nothing() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/replace_a_quote_with_two_quotes_and_with_nothing.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([4, 8]))->project(~[Id: x|$x.id, doubled: x|$x.name->replace('\\'', '\\'\\''), removed: x|$x.name->replace('\\'', ''), with_a_quote: x|$x.name->replace('x', 'it\\'s')])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/replace_a_quote_with_two_quotes_and_with_nothing"), true, false);
    }

    @Test
    public void t_reverse() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/reverse.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Reverse Name': x|$x.name->reverseString()])\n}\n", "companies_scalar/companies_string_scalar/reverse"), false, false);
    }

    @Test
    public void t_reverse_of_a_non_ascii_name_keeps_its_characters_whole() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/reverse_of_a_non_ascii_name_keeps_its_characters_whole.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([6, 7]))->project(~[Id: x|$x.id, 'Reverse Name': x|$x.name->reverseString()])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/reverse_of_a_non_ascii_name_keeps_its_characters_whole"), true, false);
    }

    @Test
    public void t_right_four() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/right_four.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Right Name': x|$x.name->substring($x.name->length() - 4)])\n}\n", "companies_scalar/companies_string_scalar/right_four"), false, false);
    }

    @Test
    public void t_right_of_a_long_a_short_a_missing_and_a_non_ascii_name() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/right_of_a_long_a_short_a_missing_and_a_non_ascii_name.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([2, 3, 5, 6, 7]))->project(~[Id: x|$x.id, 'Right Name': x|$x.name->substring($x.name->length() - 4)])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/right_of_a_long_a_short_a_missing_and_a_non_ascii_name"), true, false);
    }

    @Test
    public void t_rstrip() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/rstrip.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~['Rstrip Name': x|$x.name->rtrim()])\n}\n", "companies_scalar/companies_string_scalar/rstrip"), false, false);
    }

    @Test
    public void t_several_cases_with_a_column_as_the_first_value() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/several_cases_with_a_column_as_the_first_value.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, size: x|if(($x.id < 3), |$x.category, |if(($x.id < 5), |'mid', |'high'))])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/several_cases_with_a_column_as_the_first_value"), true, false);
    }

    @Test
    public void t_slice_negative_start() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/slice_negative_start.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Right Name': x|$x.name->substring(-4, $x.name->length())])\n}\n", "companies_scalar/companies_string_scalar/slice_negative_start"), false, false);
    }

    @Test
    public void t_slice_reverse() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/slice_reverse.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Reverse Name': x|$x.name->reverseString()])\n}\n", "companies_scalar/companies_string_scalar/slice_reverse"), false, false);
    }

    @Test
    public void t_slice_stop_only() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/slice_stop_only.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Left Name': x|$x.name->substring(0, 4)])\n}\n", "companies_scalar/companies_string_scalar/slice_stop_only"), false, false);
    }

    @Test
    public void t_starts_with_a_backslash_after_a_word() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/starts_with_a_backslash_after_a_word.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->startsWith('back\\\\'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/starts_with_a_backslash_after_a_word"), true, false);
    }

    @Test
    public void t_starts_with_a_percent_matches_the_percent_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/starts_with_a_percent_matches_the_percent_and_not_a_wildcard.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->startsWith('50%'))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/starts_with_a_percent_matches_the_percent_and_not_a_wildcard"), true, false);
    }

    @Test
    public void t_starts_with_and_ends_with_an_underscore() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/starts_with_and_ends_with_an_underscore.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->startsWith('a_') || $x.name->endsWith('_b')))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/starts_with_and_ends_with_an_underscore"), true, false);
    }

    @Test
    public void t_starts_with_and_ends_with_the_escape_character() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/starts_with_and_ends_with_the_escape_character.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->endsWith('ow!') || $x.name->startsWith('!')))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/starts_with_and_ends_with_the_escape_character"), true, false);
    }

    @Test
    public void t_strip() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/strip.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~['Strip Name': x|$x.name->trim()])\n}\n", "companies_scalar/companies_string_scalar/strip"), false, false);
    }

    @Test
    public void t_strip_removes_spaces_and_not_a_tab() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/strip_removes_spaces_and_not_a_tab.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Id: x|$x.id, strip: x|'  	 x 	  '->trim(), lstrip: x|'  	 x 	  '->ltrim(), rstrip: x|'  	 x 	  '->rtrim()])\n}\n", "companies_scalar/companies_string_scalar/strip_removes_spaces_and_not_a_tab"), false, false);
    }

    @Test
    public void t_substring_from_six() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/substring_from_six.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 3))->project(~['Substring Name': x|$x.name->substring(6)])\n}\n", "companies_scalar/companies_string_scalar/substring_from_six"), false, false);
    }

    @Test
    public void t_substring_zero_five() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/substring_zero_five.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 3))->project(~['Substring Name': x|$x.name->substring(0, 5)])\n}\n", "companies_scalar/companies_string_scalar/substring_zero_five"), false, false);
    }

    @Test
    public void t_the_empty_string_and_a_value_of_spaces_give_the_empty_string() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/the_empty_string_and_a_value_of_spaces_give_the_empty_string.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Id: x|$x.id, strip: x|'   '->trim(), lstrip: x|'   '->ltrim(), rstrip: x|'   '->rtrim(), strip_the_empty_string: x|''->trim(), right_of_the_empty_string: x|''->substring(''->length() - 4), repeat_the_empty_string: x|''->repeatString(3)])\n}\n", "companies_scalar/companies_string_scalar/the_empty_string_and_a_value_of_spaces_give_the_empty_string"), false, false);
    }

    @Test
    public void t_the_first_characters_and_a_slice_of_a_long_a_short_a_missing_and_a_non_ascii_name() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/the_first_characters_and_a_slice_of_a_long_a_short_a_missing_and_a_non_ascii_name.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.id->in([2, 3, 5, 6, 7]))->project(~[Id: x|$x.id, left: x|$x.name->substring(0, 4), from_one: x|$x.name->substring(1, $x.name->length()), one_to_four: x|$x.name->substring(1, 4)])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/the_first_characters_and_a_slice_of_a_long_a_short_a_missing_and_a_non_ascii_name"), true, false);
    }

    @Test
    public void t_the_length_of_a_text_is_compared_with_a_function_of_a_number_column() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/the_length_of_a_text_is_compared_with_a_function_of_a_number_column.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->length() > $x.id->abs()))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/the_length_of_a_text_is_compared_with_a_function_of_a_number_column"), true, false);
    }

    @Test
    public void t_the_length_of_a_text_is_compared_with_a_number_column() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/the_length_of_a_text_is_compared_with_a_number_column.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->length() > $x.id))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies_scalar/companies_string_scalar/the_length_of_a_text_is_compared_with_a_number_column"), true, false);
    }

    @Test
    public void t_upper() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/upper.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 2))->project(~['Upper Name': x|$x.name->toUpper()])\n}\n", "companies_scalar/companies_string_scalar/upper"), false, false);
    }

    @Test
    public void t_upper_and_lower_of_non_ascii_letters() throws Exception {
        LegendHarness.assertRows("companies_scalar/expected/companies_string_scalar/upper_and_lower_of_non_ascii_letters.csv", LegendHarness.run("companies_scalar/models/companies_mapping_Company.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 7))->project(~[Id: x|$x.id, upper_name: x|$x.name->toUpper(), upper_category: x|$x.category->toUpper(), lower: x|'ÀÉÎ Ñ'->toLower()])\n}\n", "companies_scalar/companies_string_scalar/upper_and_lower_of_non_ascii_letters"), false, false);
    }
}
