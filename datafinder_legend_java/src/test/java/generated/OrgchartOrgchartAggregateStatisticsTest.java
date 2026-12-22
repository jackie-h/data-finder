package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/orgchart/orgchart_aggregate_statistics: do not edit.
public class OrgchartOrgchartAggregateStatisticsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("orgchart");
    }

    @Test
    public void t_count_and_deviation_of_the_sums_of_the_reports_ids_by_manager() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate_statistics/count_and_deviation_of_the_sums_of_the_reports_ids_by_manager.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~['Manager Name': x|$x.manager.name, _1: x|$x.employees.id->sum(), _2: x|$x.employees.id->sum()])->groupBy(~['Manager Name'], ~[n: x|$x._1 : y|$y->count(), std: x|$x._2 : y|$y->stdDevSample()])->sort([ascending(~'Manager Name')])\n}\n", "orgchart/orgchart_aggregate_statistics/count_and_deviation_of_the_sums_of_the_reports_ids_by_manager"), true, false);
    }

    @Test
    public void t_quantiles_of_the_counts_of_the_reports() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate_statistics/quantiles_of_the_counts_of_the_reports.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.employees.id->count(), _1: x|$x.employees.id->count(), _2: x|$x.employees.id->count()])->aggregate(~[median: x|$x._0 : y|$y->percentile(0.5, true, true), median_that_is_there: x|$x._1 : y|$y->percentile(0.5, true, false), p25_from_the_largest: x|$x._2 : y|$y->percentile(0.25, false, true)])\n}\n", "orgchart/orgchart_aggregate_statistics/quantiles_of_the_counts_of_the_reports"), false, false);
    }

    @Test
    public void t_quantiles_of_the_sums_of_the_reports_ids() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate_statistics/quantiles_of_the_sums_of_the_reports_ids.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.employees.id->sum(), _1: x|$x.employees.id->sum(), _2: x|$x.employees.id->sum()])->aggregate(~[q25: x|$x._0 : y|$y->percentile(0.25, true, true), q25_that_is_there: x|$x._1 : y|$y->percentile(0.25, true, false), p25_from_the_largest: x|$x._2 : y|$y->percentile(0.25, false, true)])\n}\n", "orgchart/orgchart_aggregate_statistics/quantiles_of_the_sums_of_the_reports_ids"), false, false);
    }

    @Test
    public void t_statistics_of_the_counts_of_the_reports() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate_statistics/statistics_of_the_counts_of_the_reports.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.employees.id->count(), _1: x|$x.employees.id->count(), _2: x|$x.employees.id->count(), _3: x|$x.employees.id->count()])->aggregate(~[n: x|$x._0 : y|$y->count(), smallest: x|$x._1 : y|$y->min(), std: x|$x._2 : y|$y->stdDevSample(), var: x|$x._3 : y|$y->varianceSample()])\n}\n", "orgchart/orgchart_aggregate_statistics/statistics_of_the_counts_of_the_reports"), false, false);
    }

    @Test
    public void t_statistics_of_the_sums_of_the_reports_ids() throws Exception {
        LegendHarness.assertRows("orgchart/expected/orgchart_aggregate_statistics/statistics_of_the_sums_of_the_reports_ids.csv", LegendHarness.run("orgchart/models/orgchart_mapping_Employee.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Employee.all()->project(~[_0: x|$x.employees.id->sum(), _1: x|$x.employees.id->sum(), _2: x|$x.employees.id->sum(), _3: x|$x.employees.id->sum(), _4: x|$x.employees.id->sum(), _5: x|$x.employees.id->sum()])->aggregate(~[n: x|$x._0 : y|$y->count(), smallest: x|$x._1 : y|$y->min(), std: x|$x._2 : y|$y->stdDevSample(), var: x|$x._3 : y|$y->varianceSample(), std0: x|$x._4 : y|$y->stdDevPopulation(), var0: x|$x._5 : y|$y->variancePopulation()])\n}\n", "orgchart/orgchart_aggregate_statistics/statistics_of_the_sums_of_the_reports_ids"), false, false);
    }
}
