package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/diamond/diamond: do not edit.
public class DiamondDiamondTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("diamond");
    }

    @Test
    public void t_all_records() throws Exception {
        LegendHarness.assertRows("diamond/expected/diamond/all_records.csv", LegendHarness.run("diamond/models/diamond_mapping_Record.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Record.all()->project(~[Id: x|$x.id, 'Record Name': x|$x.recordName])->sort([ascending(~Id)])\n}\n", "diamond/diamond/all_records"), true, false);
    }

    @Test
    public void t_filter_by_auditable_id() throws Exception {
        LegendHarness.assertRows("diamond/expected/diamond/filter_by_auditable_id.csv", LegendHarness.run("diamond/models/diamond_mapping_Record.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Record.all()->filter(x|($x.id == 2))->project(~['Record Name': x|$x.recordName])\n}\n", "diamond/diamond/filter_by_auditable_id"), false, false);
    }

    @Test
    public void t_filter_by_created_at() throws Exception {
        LegendHarness.assertRows("diamond/expected/diamond/filter_by_created_at.csv", LegendHarness.run("diamond/models/diamond_mapping_Record.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Record.all()->filter(x|($x.createdAt == '2024-03-01'))->project(~['Record Name': x|$x.recordName])\n}\n", "diamond/diamond/filter_by_created_at"), false, false);
    }

    @Test
    public void t_filter_by_updated_at() throws Exception {
        LegendHarness.assertRows("diamond/expected/diamond/filter_by_updated_at.csv", LegendHarness.run("diamond/models/diamond_mapping_Record.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Record.all()->filter(x|($x.updatedAt == '2024-06-01'))->project(~['Record Name': x|$x.recordName])\n}\n", "diamond/diamond/filter_by_updated_at"), false, false);
    }

    @Test
    public void t_filter_by_version() throws Exception {
        LegendHarness.assertRows("diamond/expected/diamond/filter_by_version.csv", LegendHarness.run("diamond/models/diamond_mapping_Record.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Record.all()->filter(x|($x.version == 1))->project(~['Record Name': x|$x.recordName, Version: x|$x.version])\n}\n", "diamond/diamond/filter_by_version"), false, false);
    }

    @Test
    public void t_full_hierarchy_projection() throws Exception {
        LegendHarness.assertRows("diamond/expected/diamond/full_hierarchy_projection.csv", LegendHarness.run("diamond/models/diamond_mapping_Record.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Record.all()->filter(x|($x.recordName == 'Alpha'))->project(~[Id: x|$x.id, 'Created At': x|$x.createdAt, 'Updated At': x|$x.updatedAt, Version: x|$x.version, 'Record Name': x|$x.recordName])\n}\n", "diamond/diamond/full_hierarchy_projection"), false, false);
    }
}
