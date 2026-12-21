package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/companies/company: do not edit.
public class CompaniesCompanyTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("companies");
    }

    @Test
    public void t_a_combined_condition_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_combined_condition_as_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Expression: x|(($x.category == 'Finance') || $x.name->startsWith('Acme'))])->sort([ascending(~Id)])\n}\n", "companies/company/a_combined_condition_as_a_column"), true);
    }

    @Test
    public void t_a_comparison_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_comparison_as_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Expression: x|($x.category == 'Technology')])->sort([ascending(~Id)])->limit(3)\n}\n", "companies/company/a_comparison_as_a_column"), true);
    }

    @Test
    public void t_a_condition_as_a_column_next_to_a_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_condition_as_a_column_next_to_a_filter.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Finance'))->project(~[Name: x|$x.name, Expression: x|($x.id > 3)])->sort([ascending(~Id)])\n}\n", "companies/company/a_condition_as_a_column_next_to_a_filter"), true);
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_a_distance_is_compared_like_a_number() {}

    @Test
    public void t_a_limit_after_a_larger_limit_keeps_the_smaller() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_after_a_larger_limit_keeps_the_smaller.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(5)->limit(2)\n}\n", "companies/company/a_limit_after_a_larger_limit_keeps_the_smaller"), true);
    }

    @Test
    public void t_a_limit_after_a_smaller_limit_keeps_the_smaller() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_after_a_smaller_limit_keeps_the_smaller.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(2)->limit(5)\n}\n", "companies/company/a_limit_after_a_smaller_limit_keeps_the_smaller"), true);
    }

    @Test
    public void t_a_limit_then_an_offset_drops_from_the_rows_taken() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_then_an_offset_drops_from_the_rows_taken.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(3)->drop(1)\n}\n", "companies/company/a_limit_then_an_offset_drops_from_the_rows_taken"), true);
    }

    @Test
    public void t_a_limit_then_an_order_by_another_column_orders_the_rows_taken() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_limit_then_an_order_by_another_column_orders_the_rows_taken.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])->limit(3)->sort([descending(~Name)])\n}\n", "companies/company/a_limit_then_an_order_by_another_column_orders_the_rows_taken"), true);
    }

    @Test
    @Ignore("the query function distinct")
    public void t_a_limit_then_distinct_removes_repeats_from_the_rows_taken() {}

    @Test
    public void t_a_membership_test_as_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/a_membership_test_as_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|$x.id->in([1, 3])])->sort([ascending(~Id)])->limit(3)\n}\n", "companies/company/a_membership_test_as_a_column"), true);
    }

    @Test
    @Ignore("the column function is_none")
    public void t_a_null_check_as_a_column() {}

    @Test
    @Ignore("the column function replace")
    public void t_a_text_function_of_a_text_function() {}

    @Test
    @Ignore("the column function max")
    public void t_aggregate_over_a_window_keeps_every_row() {}

    @Test
    public void t_alias_again_replaces_the_name() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_again_replaces_the_name.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Second: x|$x.name])->sort([ascending(~Second)])->limit(1)\n}\n", "companies/company/alias_again_replaces_the_name"), true);
    }

    @Test
    public void t_alias_names_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_a_function_of_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Loud: x|$x.name->toUpper()])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/alias_names_a_function_of_a_column"), true);
    }

    @Test
    @Ignore("the column function count")
    public void t_alias_names_an_aggregate() {}

    @Test
    public void t_alias_names_the_columns() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_the_columns.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Company: x|$x.name, Sector: x|$x.category])->sort([ascending(~Company)])->limit(2)\n}\n", "companies/company/alias_names_the_columns"), true);
    }

    @Test
    public void t_alias_names_the_same_column_twice() throws Exception {
        LegendHarness.assertRows("companies/expected/company/alias_names_the_same_column_twice.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[A: x|$x.name, B: x|$x.name])->sort([ascending(~A)])->limit(1)\n}\n", "companies/company/alias_names_the_same_column_twice"), true);
    }

    @Test
    @Ignore("the column function all")
    public void t_all_and_any_of_a_condition_per_group() {}

    @Test
    public void t_an_offset_after_an_offset_skips_both() throws Exception {
        LegendHarness.assertRows("companies/expected/company/an_offset_after_an_offset_skips_both.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->drop(2)->drop(1)\n}\n", "companies/company/an_offset_after_an_offset_skips_both"), true);
    }

    @Test
    public void t_an_offset_then_an_order_by_another_column_orders_the_rows_left() throws Exception {
        LegendHarness.assertRows("companies/expected/company/an_offset_then_an_order_by_another_column_orders_the_rows_left.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id)])->drop(1)->sort([descending(~Name)])\n}\n", "companies/company/an_offset_then_an_order_by_another_column_orders_the_rows_left"), true);
    }

    @Test
    @Ignore("the query function distinct")
    public void t_an_offset_then_distinct_removes_repeats_from_the_rows_left() {}

    @Test
    @Ignore("the query function distinct")
    public void t_an_order_by_then_distinct() {}

    @Test
    @Ignore("the column function count")
    public void t_chained_order_by_an_aggregate_makes_it_primary() {}

    @Test
    public void t_chained_order_by_makes_the_later_sort_primary() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_makes_the_later_sort_primary.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Name)])->sort([ascending(~Category)])\n}\n", "companies/company/chained_order_by_makes_the_later_sort_primary"), true);
    }

    @Test
    public void t_chained_order_by_of_three_calls() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_of_three_calls.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Id)])->sort([descending(~Name)])->sort([ascending(~Category)])\n}\n", "companies/company/chained_order_by_of_three_calls"), true);
    }

    @Test
    public void t_chained_order_by_replaces_the_direction_of_a_column_sorted_again() throws Exception {
        LegendHarness.assertRows("companies/expected/company/chained_order_by_replaces_the_direction_of_a_column_sorted_again.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->sort([descending(~Name)])\n}\n", "companies/company/chained_order_by_replaces_the_direction_of_a_column_sorted_again"), true);
    }

    @Test
    @Ignore("the column function count")
    public void t_chained_order_by_the_same_aggregate_made_again_adds_a_sort() {}

    @Test
    @Ignore("the column function count")
    public void t_chained_order_by_the_same_aggregate_object_replaces_its_direction() {}

    @Test
    public void t_concat_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_a_function_of_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|(($x.name->toUpper() + '/') + $x.category->toLower())])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/concat_a_function_of_a_column"), true);
    }

    @Test
    public void t_concat_columns_and_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_columns_and_text.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|((($x.name + ' (') + $x.category) + ')')])->sort([ascending(~Name)])->limit(2)\n}\n", "companies/company/concat_columns_and_text"), true);
    }

    @Test
    public void t_concat_text_before_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_text_before_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|('Company: ' + $x.name)])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/concat_text_before_a_column"), true);
    }

    @Test
    public void t_concat_two_columns_with_nothing_between() throws Exception {
        LegendHarness.assertRows("companies/expected/company/concat_two_columns_with_nothing_between.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id, Expression: x|($x.name + $x.category)])->sort([ascending(~Id)])\n}\n", "companies/company/concat_two_columns_with_nothing_between"), true);
    }

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_a_result_with_its_own_order_and_limit() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_all_keeps_the_duplicate_rows() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_all_then_concatenate_removes_the_repeats_of_both() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_more_than_two_results() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_more_than_two_results_with_named_columns() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_removes_the_duplicate_rows() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_then_drop_then_take_and_drop_again() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_then_offset_and_limit() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_then_take_then_drop() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_then_take_then_slice() {}

    @Test
    @Ignore("the query function concatenate")
    public void t_concatenate_then_take_then_sort() {}

    @Test
    public void t_constant_column_is_named_constant_by_default() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_column_is_named_constant_by_default.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Constant: x|1])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/constant_column_is_named_constant_by_default"), true);
    }

    @Test
    public void t_constant_column_with_a_filter_and_no_matches() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_column_with_a_filter_and_no_matches.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'Nobody'))->project(~[Name: x|$x.name, X: x|'x'])\n}\n", "companies/company/constant_column_with_a_filter_and_no_matches"), false);
    }

    @Test
    public void t_constant_number_and_boolean_columns() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_number_and_boolean_columns.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Seven: x|7, Ratio: x|1.5, Flag: x|true])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/constant_number_and_boolean_columns"), true);
    }

    @Test
    public void t_constant_string_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/constant_string_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Greeting: x|'Hello'])->sort([ascending(~Name)])->limit(2)\n}\n", "companies/company/constant_string_column"), true);
    }

    @Test
    @Ignore("the finder method embedding")
    public void t_cosine_distance_of_each_company() {}

    @Test
    @Ignore("the finder method count")
    public void t_count_all() {}

    @Test
    @Ignore("the function count_all")
    public void t_count_all_counts_rows_per_group() {}

    @Test
    @Ignore("the column function count")
    public void t_count_distinct_is_less_than_count_where_values_repeat() {}

    @Test
    @Ignore("the column function count_distinct")
    public void t_count_distinct_of_the_whole_result() {}

    @Test
    @Ignore("the column function count_distinct")
    public void t_count_distinct_per_group() {}

    @Test
    @Ignore("the column function count_distinct")
    public void t_count_distinct_with_a_filter() {}

    @Test
    @Ignore("the finder method count")
    public void t_count_finance_category() {}

    @Test
    @Ignore("the column function count")
    public void t_count_id_attribute() {}

    @Test
    @Ignore("the column function count")
    public void t_count_name_attribute() {}

    @Test
    @Ignore("the column function count")
    public void t_count_name_ne_technology() {}

    @Test
    @Ignore("the column function count")
    public void t_count_name_technology_filter() {}

    @Test
    @Ignore("the finder method count")
    public void t_count_no_matches() {}

    @Test
    @Ignore("the finder method count")
    public void t_count_technology() {}

    @Test
    @Ignore("the finder method count")
    public void t_count_with_contains_filter() {}

    @Test
    @Ignore("the query function distinct")
    public void t_distinct_applies_before_the_limit() {}

    @Test
    @Ignore("the query function distinct")
    public void t_distinct_keeps_rows_that_differ_in_any_column() {}

    @Test
    @Ignore("the query function distinct")
    public void t_distinct_removes_repeated_rows() {}

    @Test
    @Ignore("the query function distinct")
    public void t_distinct_with_a_filter() {}

    @Test
    public void t_filter_comparing_two_expressions() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_comparing_two_expressions.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->length() > ($x.category->length() + 1)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/filter_comparing_two_expressions"), true);
    }

    @Test
    public void t_filter_on_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_a_function_of_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->toUpper() == 'ACME CORP'))->project(~[Name: x|$x.name])\n}\n", "companies/company/filter_on_a_function_of_a_column"), false);
    }

    @Test
    public void t_filter_on_an_expression_with_another_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_an_expression_with_another_filter.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.name->toUpper() == 'DELTA LTD') || (($x.id * 1) == 1)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/filter_on_an_expression_with_another_filter"), true);
    }

    @Test
    public void t_filter_on_arithmetic() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_arithmetic.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|(($x.id * 2) >= 8))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/filter_on_arithmetic"), true);
    }

    @Test
    public void t_filter_on_joined_text() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_joined_text.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|((($x.name + '/') + $x.category) == 'Beta Corp/Technology'))->project(~[Id: x|$x.id])\n}\n", "companies/company/filter_on_joined_text"), false);
    }

    @Test
    public void t_filter_on_the_length_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/filter_on_the_length_of_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->length() > 10))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/filter_on_the_length_of_a_column"), true);
    }

    @Test
    @Ignore("the keywords of first")
    public void t_first_id_per_category() {}

    @Test
    @Ignore("the finder method count")
    public void t_group_by_category_count() {}

    @Test
    @Ignore("the function count_all")
    public void t_having_a_count() {}

    @Test
    @Ignore("the column function sum")
    public void t_having_a_sum_and_a_grouping_column() {}

    @Test
    @Ignore("the column function join")
    public void t_having_on_joined_text() {}

    @Test
    @Ignore("the keywords of join")
    public void t_having_on_joined_text_ends_with_a_percent() {}

    @Test
    @Ignore("the keywords of join")
    public void t_having_on_joined_text_ends_with_a_percent_that_is_not_a_wildcard() {}

    @Test
    @Ignore("the keywords of join")
    public void t_having_on_joined_text_has_an_underscore_as_it_is() {}

    @Test
    @Ignore("the keywords of join")
    public void t_having_on_joined_text_has_an_underscore_that_is_not_a_wildcard() {}

    @Test
    @Ignore("the keywords of join")
    public void t_having_on_the_upper_case_of_joined_text() {}

    @Test
    public void t_if_as_a_filter_keeps_the_rows_where_it_is_true() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_keeps_the_rows_where_it_is_true.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if(($x.category == 'Technology'), |true, |false))->project(~[Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies/company/if_as_a_filter_keeps_the_rows_where_it_is_true"), true);
    }

    @Test
    public void t_if_as_a_filter_on_a_condition_over_a_column_of_the_row() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_on_a_condition_over_a_column_of_the_row.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if($x.name->startsWith('Acme'), |($x.id > 1), |($x.id > 3)))->project(~[Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies/company/if_as_a_filter_on_a_condition_over_a_column_of_the_row"), true);
    }

    @Test
    public void t_if_as_a_filter_with_the_values_the_other_way_round() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_as_a_filter_with_the_values_the_other_way_round.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|if(($x.category == 'Technology'), |false, |true))->project(~[Name: x|$x.name])->sort([ascending(~Id)])\n}\n", "companies/company/if_as_a_filter_with_the_values_the_other_way_round"), true);
    }

    @Test
    @Ignore("a filter that is not a condition")
    public void t_if_as_a_filter_without_otherwise_drops_the_rows_where_the_condition_fails() {}

    @Test
    public void t_if_chooses_between_two_values() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_chooses_between_two_values.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Expression: x|if(($x.category == 'Technology'), |'tech', |'other')])->sort([ascending(~Id)])->limit(3)\n}\n", "companies/company/if_chooses_between_two_values"), true);
    }

    @Test
    public void t_if_nests_for_several_cases() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_nests_for_several_cases.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id < 2), |'low', |if(($x.id < 4), |'mid', |'high'))])->sort([ascending(~Id)])\n}\n", "companies/company/if_nests_for_several_cases"), true);
    }

    @Test
    public void t_if_with_a_combined_condition() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_with_a_combined_condition.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if((($x.category == 'Technology') || ($x.id == 5)), |'yes', |'no')])->sort([ascending(~Id)])\n}\n", "companies/company/if_with_a_combined_condition"), true);
    }

    @Test
    public void t_if_with_columns_as_the_values() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_with_columns_as_the_values.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if(($x.id > 3), |$x.name, |$x.category)])->sort([ascending(~Id)])\n}\n", "companies/company/if_with_columns_as_the_values"), true);
    }

    @Test
    public void t_if_with_numbers_as_the_values() throws Exception {
        LegendHarness.assertRows("companies/expected/company/if_with_numbers_as_the_values.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Expression: x|if($x.name->startsWith('Acme'), |1, |0)])->sort([ascending(~Id)])\n}\n", "companies/company/if_with_numbers_as_the_values"), true);
    }

    @Test
    @Ignore("a column that is not a column")
    public void t_if_without_otherwise_is_missing_where_the_condition_fails() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_inner_product_of_each_company() {}

    @Test
    @Ignore("the column function power")
    public void t_integer_power_is_an_integer() {}

    @Test
    @Ignore("the keywords of join")
    public void t_join_descending() {}

    @Test
    @Ignore("the keywords of join")
    public void t_join_of_the_whole_result() {}

    @Test
    @Ignore("the keywords of join")
    public void t_join_per_group_in_an_order() {}

    @Test
    @Ignore("the column function join")
    public void t_join_without_an_order_joins_every_value() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_l2_distance_of_each_company() {}

    @Test
    @Ignore("the keywords of last")
    public void t_last_id_per_category() {}

    @Test
    public void t_limit_one() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_one.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/limit_one"), true);
    }

    @Test
    public void t_limit_three() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_three.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(3)\n}\n", "companies/company/limit_three"), true);
    }

    @Test
    public void t_limit_two_by_name() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_two_by_name.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(2)\n}\n", "companies/company/limit_two_by_name"), true);
    }

    @Test
    public void t_limit_with_filter() throws Exception {
        LegendHarness.assertRows("companies/expected/company/limit_with_filter.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Technology'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])->limit(1)\n}\n", "companies/company/limit_with_filter"), true);
    }

    @Test
    @Ignore("the column function matches")
    public void t_matches_a_regular_expression_anywhere_in_the_text() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_by_cosine_distance_is_the_closest_first() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_by_inner_product_is_the_largest_first() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_by_l2_distance_is_the_closest_first() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_in_each_category_is_a_rank_within_the_category() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_of_the_rows_a_filter_leaves() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_puts_a_company_with_no_embedding_last() {}

    @Test
    @Ignore("the finder method embedding")
    public void t_nearest_with_its_distance_selected() {}

    @Test
    @Ignore("the column function matches")
    public void t_negate_a_regular_expression_match() {}

    @Test
    public void t_negate_a_string_test_with_a_tilde() throws Exception {
        LegendHarness.assertRows("companies/expected/company/negate_a_string_test_with_a_tilde.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|!($x.name->startsWith('Acme')))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/negate_a_string_test_with_a_tilde"), true);
    }

    @Test
    public void t_not_equal_on_an_expression() throws Exception {
        LegendHarness.assertRows("companies/expected/company/not_equal_on_an_expression.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name->toLower() != 'acme corp'))->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(2)\n}\n", "companies/company/not_equal_on_an_expression"), true);
    }

    @Test
    @Ignore("the query function distinct")
    public void t_offset_applies_after_distinct() {}

    @Test
    public void t_offset_past_the_end_is_empty() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_past_the_end_is_empty.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->drop(10)\n}\n", "companies/company/offset_past_the_end_is_empty"), true);
    }

    @Test
    public void t_offset_skips_the_first_rows() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_skips_the_first_rows.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->drop(2)\n}\n", "companies/company/offset_skips_the_first_rows"), true);
    }

    @Test
    public void t_offset_then_limit_is_a_page() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_then_limit_is_a_page.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])->drop(1)->limit(2)\n}\n", "companies/company/offset_then_limit_is_a_page"), true);
    }

    @Test
    public void t_offset_zero_changes_nothing() throws Exception {
        LegendHarness.assertRows("companies/expected/company/offset_zero_changes_nothing.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->drop(0)->limit(2)\n}\n", "companies/company/offset_zero_changes_nothing"), true);
    }

    @Test
    @Ignore("the keywords of std")
    public void t_population_standard_deviation() {}

    @Test
    @Ignore("the keywords of var")
    public void t_population_variance() {}

    @Test
    @Ignore("the keywords of qcut")
    public void t_qcut_two_buckets() {}

    @Test
    @Ignore("the keywords of rank")
    public void t_rank_dense_with_partition_by_category() {}

    @Test
    @Ignore("the keywords of rank")
    public void t_rank_method_first() {}

    @Test
    @Ignore("the keywords of rank")
    public void t_rank_min_by_id() {}

    @Test
    @Ignore("the keywords of rank")
    public void t_rank_pct() {}

    @Test
    @Ignore("the keywords of rank")
    public void t_rank_pct_method_max() {}

    @Test
    @Ignore("the column function var")
    public void t_sample_variance() {}

    @Test
    @Ignore("the keywords of shift")
    public void t_shift_lag_second_row() {}

    @Test
    @Ignore("the keywords of shift")
    public void t_shift_lead_last_row() {}

    @Test
    @Ignore("the query function slice")
    public void t_slice_is_start_up_to_stop() {}

    @Test
    @Ignore("a slice node")
    public void t_slice_the_result_of_a_function() {}

    @Test
    @Ignore("the column function min")
    public void t_smallest_and_largest_text() {}

    @Test
    public void t_sort_by_a_concat_descending() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_a_concat_descending.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~Expression)])\n}\n", "companies/company/sort_by_a_concat_descending"), true);
    }

    @Test
    public void t_sort_by_a_function_of_a_column_descending() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_a_function_of_a_column_descending.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~'Upper Name')])\n}\n", "companies/company/sort_by_a_function_of_a_column_descending"), true);
    }

    @Test
    @Ignore("the column function count")
    public void t_sort_by_an_aggregate_ascending() {}

    @Test
    @Ignore("the column function count")
    public void t_sort_by_an_aggregate_descending_then_a_column() {}

    @Test
    public void t_sort_by_category_asc_name_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_category_asc_name_asc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Category), ascending(~Name)])\n}\n", "companies/company/sort_by_category_asc_name_asc"), true);
    }

    @Test
    public void t_sort_by_category_asc_name_desc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_category_asc_name_desc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name, Category: x|$x.category])->sort([ascending(~Category), descending(~Name)])\n}\n", "companies/company/sort_by_category_asc_name_desc"), true);
    }

    @Test
    public void t_sort_by_id_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_id_asc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "companies/company/sort_by_id_asc"), true);
    }

    @Test
    public void t_sort_by_id_desc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_id_desc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~Id)])\n}\n", "companies/company/sort_by_id_desc"), true);
    }

    @Test
    public void t_sort_by_name_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_name_asc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/sort_by_name_asc"), true);
    }

    @Test
    public void t_sort_by_name_desc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_by_name_desc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Name: x|$x.name])->sort([descending(~Name)])\n}\n", "companies/company/sort_by_name_desc"), true);
    }

    @Test
    public void t_sort_filter_technology_asc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/sort_filter_technology_asc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.category == 'Technology'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/sort_filter_technology_asc"), true);
    }

    @Test
    public void t_starts_with_on_a_function_of_a_column() throws Exception {
        LegendHarness.assertRows("companies/expected/company/starts_with_on_a_function_of_a_column.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->toUpper()->startsWith('ACME'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/starts_with_on_a_function_of_a_column"), true);
    }

    @Test
    @Ignore("the finder method count")
    public void t_string_category_ne_technology() {}

    @Test
    public void t_string_category_starts_with_fin() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_category_starts_with_fin.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.category->startsWith('Fin'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_category_starts_with_fin"), true);
    }

    @Test
    public void t_string_contains_acme() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_contains_acme.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('Acme'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_contains_acme"), true);
    }

    @Test
    public void t_string_contains_corp() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_contains_corp.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->contains('Corp'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_contains_corp"), true);
    }

    @Test
    public void t_string_ends_with_corp() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_ends_with_corp.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->endsWith('Corp'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_ends_with_corp"), true);
    }

    @Test
    public void t_string_ends_with_llc() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_ends_with_llc.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->endsWith('LLC'))->project(~[Name: x|$x.name])\n}\n", "companies/company/string_ends_with_llc"), false);
    }

    @Test
    public void t_string_eq_exact_match() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_eq_exact_match.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'Acme Corp'))->project(~[Name: x|$x.name])\n}\n", "companies/company/string_eq_exact_match"), false);
    }

    @Test
    public void t_string_eq_operator() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_eq_operator.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|($x.name == 'Acme Corp'))->project(~[Name: x|$x.name])\n}\n", "companies/company/string_eq_operator"), false);
    }

    @Test
    public void t_string_is_in() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_is_in.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->in(['Acme Corp', 'Gamma LLC']))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_is_in"), true);
    }

    @Test
    @Ignore("the column function is_not_in")
    public void t_string_is_not_in() {}

    @Test
    @Ignore("the finder method count")
    public void t_string_ne_excludes_row() {}

    @Test
    public void t_string_starts_with_acme() throws Exception {
        LegendHarness.assertRows("companies/expected/company/string_starts_with_acme.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->filter(x|$x.name->startsWith('Acme'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "companies/company/string_starts_with_acme"), true);
    }

    @Test
    @Ignore("the column function sum")
    public void t_sum_of_a_conditional_per_group() {}

    @Test
    @Ignore("the column function sum")
    public void t_sum_of_a_constant_counts_the_rows() {}

    @Test
    @Ignore("the column function sum")
    public void t_sum_of_arithmetic() {}

    @Test
    public void t_text_functions_chain() throws Exception {
        LegendHarness.assertRows("companies/expected/company/text_functions_chain.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~['Length Upper Name': x|$x.name->toUpper()->length()])->sort([ascending(~Name)])->limit(2)\n}\n", "companies/company/text_functions_chain"), true);
    }

    @Test
    public void t_the_highest_three_are_the_first_of_a_descending_order() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_highest_three_are_the_first_of_a_descending_order.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([descending(~Id)])->limit(3)\n}\n", "companies/company/the_highest_three_are_the_first_of_a_descending_order"), true);
    }

    @Test
    public void t_the_lowest_three_in_a_descending_order() throws Exception {
        LegendHarness.assertRows("companies/expected/company/the_lowest_three_in_a_descending_order.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Id: x|$x.id])->sort([ascending(~Id)])->limit(3)->sort([descending(~Id)])\n}\n", "companies/company/the_lowest_three_in_a_descending_order"), true);
    }

    @Test
    @Ignore("the column function power")
    public void t_the_type_of_a_power_of_an_integer() {}

    @Test
    @Ignore("the column function ceil")
    public void t_the_type_of_a_power_of_the_ceil_and_floor_of_an_integer() {}

    @Test
    @Ignore("the keywords of join")
    public void t_the_upper_case_of_joined_text_in_a_select() {}

    @Test
    @Ignore("the column function count_distinct")
    public void t_two_counts_compared_in_a_select_are_compared_with_a_plain_equals() {}

    @Test
    public void t_without_distinct_rows_repeat() throws Exception {
        LegendHarness.assertRows("companies/expected/company/without_distinct_rows_repeat.csv", LegendHarness.run("###Pure\nClass spec::Company\n{\n  id: Integer[1];\n  name: String[1];\n  category: String[0..1];\n}\n\n###Relational\nDatabase spec::DB\n(\n  Schema main\n  (\n    Table companies\n    (\n      id INTEGER PRIMARY KEY,\n      name VARCHAR(200),\n      category VARCHAR(200)\n    )\n  )\n)\n\n###Mapping\nMapping spec::Mapping\n(\n  spec::Company: Relational\n  {\n    id: [spec::DB]main.companies.id,\n    name: [spec::DB]main.companies.name,\n    category: [spec::DB]main.companies.category\n  }\n)\n\n###Runtime\nRuntime spec::Runtime\n{\n  mappings: [ spec::Mapping ];\n  connections:\n  [\n    spec::DB:\n    [\n      c1: #{\n        RelationalDatabaseConnection\n        {\n          type: Postgres;\n          specification: Static { name: 'specs'; host: '${HOST}'; port: ${PORT}; };\n          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };\n        }\n      }#\n    ]\n  ];\n}\n\n###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Company.all()->project(~[Category: x|$x.category])->sort([ascending(~Category)])\n}\n", "companies/company/without_distinct_rows_repeat"), true);
    }
}
