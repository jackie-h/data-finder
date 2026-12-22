package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/processing_snapshot/processing_snapshot_position: do not edit.
public class ProcessingSnapshotProcessingSnapshotPositionTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("processing_snapshot");
    }

    @Test
    public void t_a_navigation_given_another_time_reads_the_snapshot_of_that_time() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_position/a_navigation_given_another_time_reads_the_snapshot_of_that_time.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Position.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Position.all()->project(~[Id: x|$x.id, 'Quotes Price': x|$x.quotes->filter(e|$e.processing_time == %2024-01-02T09:00:00).price])->sort([ascending(~Id)])\n}\n", "processing_snapshot/processing_snapshot_position/a_navigation_given_another_time_reads_the_snapshot_of_that_time"), true, false);
    }

    @Test
    public void t_a_navigation_is_read_at_the_time_it_is_given() throws Exception {
        LegendHarness.assertRows("processing_snapshot/expected/processing_snapshot_position/a_navigation_is_read_at_the_time_it_is_given.csv", LegendHarness.run("processing_snapshot/models/processing_snapshot_mapping_Position.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Position.all()->project(~[Id: x|$x.id, 'Quotes Price': x|$x.quotes->filter(e|$e.processing_time == %2024-01-01T09:00:00).price])->sort([ascending(~Id)])\n}\n", "processing_snapshot/processing_snapshot_position/a_navigation_is_read_at_the_time_it_is_given"), true, false);
    }
}
