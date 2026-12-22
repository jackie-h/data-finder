package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_firm_x_person: do not edit.
public class SqlQueriesSqlQueriesFirmXPersonTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_query_restricted_by_an_inner_join_and_a_filter() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm_x_person/a_query_restricted_by_an_inner_join_and_a_filter.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_FirmXPerson.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::FirmXPerson.all()->project(~[Id: x|$x.id, FirstName: x|$x.firstName])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_firm_x_person/a_query_restricted_by_an_inner_join_and_a_filter"), true, false);
    }
}
