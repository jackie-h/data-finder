package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_query_sets/sql_query_sets_application: do not edit.
public class SqlQuerySetsSqlQuerySetsApplicationTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_query_sets");
    }

    @Test
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_a_constant_of_a_set_is_a_column_of_its_query() {}

    @Test
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_a_filter_on_an_embedded_property_of_the_union() {}

    @Test
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_an_embedded_object_is_read_from_the_columns_of_the_set_a_row_is_of() {}

    @Test
    @Ignore("the mapping puts the queries of a class together as sets of a union")
    public void t_an_object_embedded_in_an_embedded_object() {}
}
