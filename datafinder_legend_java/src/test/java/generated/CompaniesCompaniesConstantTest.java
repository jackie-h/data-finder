package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies/companies_constant: do not edit.
public class CompaniesCompaniesConstantTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies");
    }

    @Test
    public void t_a_bare_double_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_bare_double_constant.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Constant: x|1.5])\n}\n", "companies/companies_constant/a_bare_double_constant"), false);
    }

    @Test
    public void t_a_bare_integer_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_bare_integer_constant.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Constant: x|5])\n}\n", "companies/companies_constant/a_bare_integer_constant"), false);
    }

    @Test
    @Ignore("a interval node")
    public void t_a_few_microseconds_added_to_and_taken_from_a_datetime_constant() {}

    @Test
    @Ignore("the column function add_days")
    public void t_a_function_of_a_datetime_constant_is_ordered_like_a_date() {}

    @Test
    @Ignore("a interval node")
    public void t_a_negative_interval_added_to_and_taken_from_a_datetime_constant() {}

    @Test
    public void t_a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('50% off'->contains('50%') && !('50 percent'->contains('50%'))) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_percent_in_a_pattern_is_a_percent_and_not_a_wildcard"), false);
    }

    @Test
    @Ignore("the column function matches")
    public void t_a_regular_expression_matches_anywhere_in_the_text() {}

    @Test
    @Ignore("the column function matches")
    public void t_a_regular_expression_that_is_anchored_matches_only_there() {}

    @Test
    public void t_a_text_constant_function_compares_with_a_column_function() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_text_constant_function_compares_with_a_column_function.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('Acme Corp'->toUpper() == $x.name->toUpper()) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/a_text_constant_function_compares_with_a_column_function"), false);
    }

    @Test
    public void t_a_whole_number_written_as_a_double_constant() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/a_whole_number_written_as_a_double_constant.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[Constant: x|5.0])\n}\n", "companies/companies_constant/a_whole_number_written_as_a_double_constant"), false);
    }

    @Test
    public void t_an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('a_c'->startsWith('a_') && !('abc'->startsWith('a_'))) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/an_underscore_in_a_pattern_is_an_underscore_and_not_a_wildcard"), false);
    }

    @Test
    @Ignore("the column function ceil")
    public void t_ceil_and_floor_of_a_negative_number() {}

    @Test
    @Ignore("the column function diff_days")
    public void t_date_constant_difference() {}

    @Test
    @Ignore("the column function first_day_of_week")
    public void t_date_constant_first_day_of_a_period() {}

    @Test
    @Ignore("the column function add_days")
    public void t_date_constant_moved() {}

    @Test
    @Ignore("the column function year")
    public void t_date_constant_part_compares_with_a_number() {}

    @Test
    @Ignore("the column function year")
    public void t_date_constant_parts() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2023_12_31_to_2024_01_01() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_02_29_to_2025_02_28() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_04_to_2024_03_10() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_04_to_2024_03_31() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_11_to_2024_03_10() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_31_to_2024_03_04() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_03_31_to_2024_04_01() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2024_06_15_to_2024_06_15() {}

    @Test
    @Ignore("the column function diff_years")
    public void t_date_difference_counts_the_boundaries_crossed_2025_01_06_to_2025_01_05() {}

    @Test
    @Ignore("the column function diff_hours")
    public void t_datetime_constant_difference() {}

    @Test
    @Ignore("the column function add_hours")
    public void t_datetime_constant_moved() {}

    @Test
    @Ignore("the column function year")
    public void t_datetime_constant_parts() {}

    @Test
    @Ignore("the column function diff_hours")
    public void t_datetime_difference_counts_the_boundaries_crossed_080000_to_10_085959() {}

    @Test
    @Ignore("the column function diff_hours")
    public void t_datetime_difference_counts_the_boundaries_crossed_085959_to_10_090000() {}

    @Test
    @Ignore("the column function diff_hours")
    public void t_datetime_difference_counts_the_boundaries_crossed_090100_to_10_085900() {}

    @Test
    @Ignore("the column function diff_hours")
    public void t_datetime_difference_counts_the_boundaries_crossed_235959_to_01_000000() {}

    @Test
    @Ignore("the column function diff_hours")
    public void t_datetime_difference_counts_the_boundaries_crossed_235959_to_11_000000() {}

    @Test
    @Ignore("the column function abs")
    public void t_decimal_constant_functions() {}

    @Test
    @Ignore("the column function ceil")
    public void t_float_constant_functions() {}

    @Test
    @Ignore("the column function sin")
    public void t_float_constant_trigonometry() {}

    @Test
    @Ignore("the column function strip")
    public void t_functions_of_a_text_constant_chain() {}

    @Test
    @Ignore("the column function abs")
    public void t_integer_constant_function_is_an_integer_in_arithmetic() {}

    @Test
    @Ignore("the column function abs")
    public void t_integer_constant_functions() {}

    @Test
    public void t_not_over_a_pattern_with_a_percent_in_it() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/not_over_a_pattern_with_a_percent_in_it.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(!('100% sure'->startsWith('1%')) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/not_over_a_pattern_with_a_percent_in_it"), false);
    }

    @Test
    @Ignore("the column function round")
    public void t_round_of_a_decimal_halfway_rounds_to_the_even_number() {}

    @Test
    @Ignore("the column function round")
    public void t_round_of_a_value_halfway_rounds_to_the_even_number() {}

    @Test
    @Ignore("the column function strip")
    public void t_text_constant_case_and_trimming() {}

    @Test
    @Ignore("the column function matches")
    public void t_text_constant_contains_and_matches() {}

    @Test
    public void t_text_constant_default_column_name_is_the_function_and_the_value() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_default_column_name_is_the_function_and_the_value.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~['Length Hello': x|'Hello'->length(), 'Upper Hello': x|'Hello'->toUpper()])\n}\n", "companies/companies_constant/text_constant_default_column_name_is_the_function_and_the_value"), false);
    }

    @Test
    public void t_text_constant_joins_with_text() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_joins_with_text.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.id == 1))->project(~[after: x|('a' + 'b'), before: x|('z' + 'a'), column: x|('a' + $x.name)])\n}\n", "companies/companies_constant/text_constant_joins_with_text"), false);
    }

    @Test
    @Ignore("the column function left")
    public void t_text_constant_length_and_pieces() {}

    @Test
    public void t_text_constant_pattern_test_that_fails_keeps_none() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_pattern_test_that_fails_keeps_none.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|'Hello'->endsWith('x'))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/text_constant_pattern_test_that_fails_keeps_none"), false);
    }

    @Test
    public void t_text_constant_pattern_test_that_holds_keeps_the_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/text_constant_pattern_test_that_holds_keeps_the_rows.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|('Hello'->startsWith('He') && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/text_constant_pattern_test_that_holds_keeps_the_rows"), false);
    }

    @Test
    public void t_the_escape_character_in_a_pattern_is_itself() throws Exception {
        LegendHarness.assertRows("companies/expected/companies_constant/the_escape_character_in_a_pattern_is_itself.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(('wow!'->endsWith('w!') && !('wow'->endsWith('w!'))) && ($x.id == 1)))->project(~[Id: x|$x.id])\n}\n", "companies/companies_constant/the_escape_character_in_a_pattern_is_itself"), false);
    }

    @Test
    @Ignore("the column function microsecond")
    public void t_the_microsecond_of_a_datetime_constant() {}
}
