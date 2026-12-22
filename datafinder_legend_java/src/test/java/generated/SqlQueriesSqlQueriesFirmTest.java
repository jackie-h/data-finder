package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_firm: do not edit.
public class SqlQueriesSqlQueriesFirmTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_count_of_a_query_by_each_firm_is_one() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm/a_count_of_a_query_by_each_firm_is_one.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->project(~[LegalName: x|$x.legalName, _1: x|1])->groupBy(~[LegalName], ~[n: x|$x._1 : y|$y->count()])->sort([ascending(~LegalName)])\n}\n", "sql_queries/sql_queries_firm/a_count_of_a_query_by_each_firm_is_one"), true, false);
    }

    @Test
    public void t_a_count_of_a_query_is_a_count_of_its_rows() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm/a_count_of_a_query_is_a_count_of_its_rows.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->project(~[_0: x|1])->aggregate(~[n: x|$x._0 : y|$y->count()])\n}\n", "sql_queries/sql_queries_firm/a_count_of_a_query_is_a_count_of_its_rows"), false, false);
    }

    @Test
    public void t_a_distinct_query_gives_each_firm_once() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm/a_distinct_query_gives_each_firm_once.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->project(~[Id: x|$x.id, LegalName: x|$x.legalName])->sort([ascending(~Id)])\n}\n", "sql_queries/sql_queries_firm/a_distinct_query_gives_each_firm_once"), true, false);
    }

    @Test
    public void t_a_join_from_a_query_back_to_the_table_it_reads() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_firm/a_join_from_a_query_back_to_the_table_it_reads.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Firm.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Firm.all()->project(~[LegalName: x|$x.legalName, 'Employees FirstName': x|$x.employees.firstName])->sort([ascending(~LegalName), ascending(~'Employees FirstName')])\n}\n", "sql_queries/sql_queries_firm/a_join_from_a_query_back_to_the_table_it_reads"), true, false);
    }
}
