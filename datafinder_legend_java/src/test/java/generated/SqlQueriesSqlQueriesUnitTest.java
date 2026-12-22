package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/sql_queries/sql_queries_unit: do not edit.
public class SqlQueriesSqlQueriesUnitTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("sql_queries");
    }

    @Test
    public void t_a_filter_on_the_parent() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_unit/a_filter_on_the_parent.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Unit.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Unit.all()->filter(x|($x.parent.name == 'Root'))->project(~[Name: x|$x.name])->sort([ascending(~Name)])\n}\n", "sql_queries/sql_queries_unit/a_filter_on_the_parent"), true, false);
    }

    @Test
    public void t_a_query_is_joined_to_a_second_copy_of_itself_through_its_parent() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_unit/a_query_is_joined_to_a_second_copy_of_itself_through_its_parent.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Unit.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Unit.all()->project(~[Name: x|$x.name, 'Parent Name': x|$x.parent.name, _s0: x|$x.id])->sort([ascending(~_s0)])->select(~[Name, 'Parent Name'])\n}\n", "sql_queries/sql_queries_unit/a_query_is_joined_to_a_second_copy_of_itself_through_its_parent"), true, false);
    }

    @Test
    public void t_the_children_of_a_unit() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_unit/the_children_of_a_unit.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Unit.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Unit.all()->filter(x|($x.name == 'Sales'))->project(~[Name: x|$x.name, 'Children Name': x|$x.children.name])\n}\n", "sql_queries/sql_queries_unit/the_children_of_a_unit"), false, false);
    }

    @Test
    public void t_the_parent_of_a_parent() throws Exception {
        LegendHarness.assertRows("sql_queries/expected/sql_queries_unit/the_parent_of_a_parent.csv", LegendHarness.run("sql_queries/models/sql_queries_mapping_Unit.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Unit.all()->filter(x|($x.name == 'EMEA Sales'))->project(~[Name: x|$x.name, 'Parent Parent Name': x|$x.parent.parent.name])\n}\n", "sql_queries/sql_queries_unit/the_parent_of_a_parent"), false, false);
    }
}
