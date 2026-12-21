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
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_a_filter_on_the_union_reads_the_rows_of_every_set() {}

    @Test
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_an_association_that_names_the_retail_set_joins_the_orders_of_a_retail_customer_and_not_of_a_corporate_one_with_the_same_id() {}

    @Test
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_the_customers_of_both_sets_are_one_class_and_an_id_in_both_is_two_customers() {}
}
