package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/processing_snapshot/processing_snapshot_quote: do not edit.
public class ProcessingSnapshotProcessingSnapshotQuoteTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("processing_snapshot");
    }

    @Test
    public void t_a_later_time_gets_the_rows_taken_then() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_quote/a_later_time_gets_the_rows_taken_then.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2024-01-02T09:00:00)->project(~[Symbol: x|$x.symbol, Price: x|$x.price])\n}\n", "processing_snapshot/processing_snapshot_quote/a_later_time_gets_the_rows_taken_then"), false, false);
    }

    @Test
    public void t_a_range_leaves_out_rows_taken_after_it() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_quote/a_range_leaves_out_rows_taken_after_it.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.allVersionsInRange(%2024-01-01T00:00:00, %2024-01-01T23:59:59)->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "processing_snapshot/processing_snapshot_quote/a_range_leaves_out_rows_taken_after_it"), true, false);
    }

    @Test
    public void t_a_time_between_snapshots_finds_nothing() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_quote/a_time_between_snapshots_finds_nothing.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2024-01-01T10:00:00)->project(~[Symbol: x|$x.symbol])\n}\n", "processing_snapshot/processing_snapshot_quote/a_time_between_snapshots_finds_nothing"), false, false);
    }

    @Test
    public void t_every_row_taken_in_a_range_of_times() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_quote/every_row_taken_in_a_range_of_times.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.allVersionsInRange(%2024-01-01T09:00:00, %2024-01-02T09:00:00)->project(~[Symbol: x|$x.symbol, Price: x|$x.price])->sort([ascending(~Symbol), ascending(~Price)])\n}\n", "processing_snapshot/processing_snapshot_quote/every_row_taken_in_a_range_of_times"), true, false);
    }

    @Test
    public void t_the_rows_taken_at_a_time() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_quote/the_rows_taken_at_a_time.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2024-01-01T09:00:00)->project(~[Symbol: x|$x.symbol, Price: x|$x.price])->sort([ascending(~Symbol)])\n}\n", "processing_snapshot/processing_snapshot_quote/the_rows_taken_at_a_time"), true, false);
    }

    @Test
    public void t_the_time_is_compared_whole_so_a_date_alone_is_midnight() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_quote/the_time_is_compared_whole_so_a_date_alone_is_midnight.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Quote.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Quote.all(%2024-01-01)->project(~[Symbol: x|$x.symbol])\n}\n", "processing_snapshot/processing_snapshot_quote/the_time_is_compared_whole_so_a_date_alone_is_midnight"), false, false);
    }
}
