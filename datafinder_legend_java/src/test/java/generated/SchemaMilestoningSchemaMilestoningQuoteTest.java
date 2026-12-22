package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/schema_milestoning/schema_milestoning_quote: do not edit.
public class SchemaMilestoningSchemaMilestoningQuoteTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("schema_milestoning");
    }

    @Test
    public void t_a_processing_time_before_a_row_was_replaced_gets_the_earlier_version() throws Exception {
        LegendHarness.assertRows("schema_milestoning/expected/schema_milestoning_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version.csv", LegendHarness.run("schema_milestoning/models/schema_milestoning_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2020-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "schema_milestoning/schema_milestoning_quote/a_processing_time_before_a_row_was_replaced_gets_the_earlier_version"), true, false);
    }

    @Test
    public void t_a_row_whose_business_range_has_ended_is_left_out() throws Exception {
        LegendHarness.assertRows("schema_milestoning/expected/schema_milestoning_quote/a_row_whose_business_range_has_ended_is_left_out.csv", LegendHarness.run("schema_milestoning/models/schema_milestoning_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2023-01-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "schema_milestoning/schema_milestoning_quote/a_row_whose_business_range_has_ended_is_left_out"), true, false);
    }

    @Test
    public void t_a_table_of_a_schema_reads_the_columns_and_infinities_of_its_scheme() throws Exception {
        LegendHarness.assertRows("schema_milestoning/expected/schema_milestoning_quote/a_table_of_a_schema_reads_the_columns_and_infinities_of_its_scheme.csv", LegendHarness.run("schema_milestoning/models/schema_milestoning_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2021-06-01T00:00:00, %2021-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "schema_milestoning/schema_milestoning_quote/a_table_of_a_schema_reads_the_columns_and_infinities_of_its_scheme"), true, false);
    }
}
