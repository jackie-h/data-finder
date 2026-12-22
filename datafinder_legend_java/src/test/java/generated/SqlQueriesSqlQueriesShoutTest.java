package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_shout: do not edit.
public class SqlQueriesSqlQueriesShoutTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_query_that_reads_another_query() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_shout/a_query_that_reads_another_query.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Shout.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Shout.all()->project(~[Id: x|$x.id, Text: x|$x.text])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_shout/a_query_that_reads_another_query"), true, false);
    }
}
