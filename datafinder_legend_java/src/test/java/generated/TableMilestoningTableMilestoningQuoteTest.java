package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/table_milestoning/table_milestoning_quote: do not edit.
public class TableMilestoningTableMilestoningQuoteTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("table_milestoning");
    }

    @Test
    public void t_a_row_that_is_not_yet_ended_or_replaced_is_there_at_an_earlier_date() throws Exception {
        LegendHarness.assertRows("table_milestoning/expected/table_milestoning_quote/a_row_that_is_not_yet_ended_or_replaced_is_there_at_an_earlier_date.csv", LegendHarness.run("table_milestoning/models/table_milestoning_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2024-02-01, %2024-04-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "table_milestoning/table_milestoning_quote/a_row_that_is_not_yet_ended_or_replaced_is_there_at_an_earlier_date"), true, false);
    }

    @Test
    public void t_a_table_that_names_its_scheme_and_no_more_has_the_scheme_as_it_is() throws Exception {
        LegendHarness.assertRows("table_milestoning/expected/table_milestoning_quote/a_table_that_names_its_scheme_and_no_more_has_the_scheme_as_it_is.csv", LegendHarness.run("table_milestoning/models/table_milestoning_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2024-06-02, %2024-06-01)->project(~[Code: x|$x.code, Amount: x|$x.amount])->sort([ascending(~Code)])\n}\n", "table_milestoning/table_milestoning_quote/a_table_that_names_its_scheme_and_no_more_has_the_scheme_as_it_is"), true, false);
    }
}
