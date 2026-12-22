package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/salary: do not edit.
public class OrgchartSalaryTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_a_decimal_column_is_greater_than_an_expression_of_another() throws Exception {
        LegendHarness.assertRows("orgchart/expected/salary/a_decimal_column_is_greater_than_an_expression_of_another.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Salary.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Salary.all(%2024-06-01T00:00:00)->filter(x|($x.salary > ($x.budget + 1000)))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/salary/a_decimal_column_is_greater_than_an_expression_of_another"), true, false);
    }

    @Test
    public void t_a_decimal_column_is_not_equal_to_a_value() throws Exception {
        LegendHarness.assertRows("orgchart/expected/salary/a_decimal_column_is_not_equal_to_a_value.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Salary.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Salary.all(%2024-06-01T00:00:00)->filter(x|($x.budget != 50000D))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/salary/a_decimal_column_is_not_equal_to_a_value"), true, false);
    }

    @Test
    public void t_an_expression_of_a_decimal_column_is_less_than_another_column() throws Exception {
        LegendHarness.assertRows("orgchart/expected/salary/an_expression_of_a_decimal_column_is_less_than_another_column.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Salary.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Salary.all(%2024-06-01T00:00:00)->filter(x|(($x.budget - 1000) < $x.salary))->project(~[Id: x|$x.id])->sort([ascending(~Id)])\n}\n", "orgchart/salary/an_expression_of_a_decimal_column_is_less_than_another_column"), true, false);
    }

    @Test
    public void t_two_decimal_columns_compared() throws Exception {
        LegendHarness.assertRows("orgchart/expected/salary/two_decimal_columns_compared.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Salary.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Salary.all(%2024-06-01T00:00:00)->project(~[Id: x|$x.id, lt: x|($x.salary < $x.budget), lte: x|($x.salary <= $x.budget), gt: x|($x.salary > $x.budget), gte: x|($x.salary >= $x.budget), eq: x|($x.salary == $x.budget), ne: x|($x.salary != $x.budget)])->sort([ascending(~Id)])\n}\n", "orgchart/salary/two_decimal_columns_compared"), true, false);
    }
}
