package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_query_sets/sql_query_sets_customer: do not edit.
public class SqlQuerySetsSqlQuerySetsCustomerTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_query_sets");
    }

    @Test
    public void t_a_filter_on_the_union_reads_the_rows_of_every_set() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_customer/a_filter_on_the_union_reads_the_rows_of_every_set.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all()->filter(x|($x.id == 1))->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "sql_query_sets/sql_query_sets_customer/a_filter_on_the_union_reads_the_rows_of_every_set"), true, false);
    }

    @Test
    public void t_an_association_that_names_the_retail_set_joins_the_orders_of_a_retail_customer_and_not_of_a_corporate_one_with_the_same_id() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_customer/an_association_that_names_the_retail_set_joins_the_orders_of_a_retail_customer_and_not_of_a_corporate_one_with_the_same_id.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all()->project(~[Name: x|$x.name, 'Orders Amount': x|$x.orders.amount])->sort([ascending(~Name)])\n}\n", "sql_query_sets/sql_query_sets_customer/an_association_that_names_the_retail_set_joins_the_orders_of_a_retail_customer_and_not_of_a_corporate_one_with_the_same_id"), true, false);
    }

    @Test
    public void t_the_customers_of_both_sets_are_one_class_and_an_id_in_both_is_two_customers() throws Exception {
        LegendHarness.assertRows("sql_query_sets/expected/sql_query_sets_customer/the_customers_of_both_sets_are_one_class_and_an_id_in_both_is_two_customers.csv", LegendHarness.run("sql_query_sets/models/sql_query_sets_mapping_Customer.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Customer.all()->project(~[Id: x|$x.id, Name: x|$x.name])->sort([ascending(~Id), ascending(~Name)])\n}\n", "sql_query_sets/sql_query_sets_customer/the_customers_of_both_sets_are_one_class_and_an_id_in_both_is_two_customers"), true, false);
    }
}
