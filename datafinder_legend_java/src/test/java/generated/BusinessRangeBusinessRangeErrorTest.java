package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/business_range/business_range_error: do not edit.
public class BusinessRangeBusinessRangeErrorTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("business_range");
    }

    @Test
    public void t_a_business_date_that_is_a_number() throws Exception {
        LegendHarness.assertError("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%20240601)->project(~[Code: x|$x.code])\n}\n", "type", "A business date must be text or a date");
    }

    @Test
    public void t_a_business_date_written_in_another_format() throws Exception {
        LegendHarness.assertError("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.all(%01/06/2024)->project(~[Code: x|$x.code])\n}\n", "value", "A business date written as text must be 'YYYY-MM-DD'");
    }

    @Test
    @Ignore("a range with no start or no end: Pure's allVersionsInRange takes both dates")
    public void t_a_date_range_with_no_end() {}

    @Test
    @Ignore("a range with no start or no end: Pure's allVersionsInRange takes both dates")
    public void t_a_date_range_with_no_start() {}

    @Test
    @Ignore("a range with no start or no end: Pure's allVersionsInRange takes both dates")
    public void t_a_date_range_with_no_start_and_no_end() {}

    @Test
    public void t_a_date_range_written_in_another_format() throws Exception {
        LegendHarness.assertError("business_range/models/business_range_mapping_Rate.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Rate.allVersionsInRange(%01/01/2024, %2024-12-31)->project(~[Code: x|$x.code])\n}\n", "value", "A business date written as text must be 'YYYY-MM-DD'");
    }

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_of_a_date_range() {}

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_business_date() {}
}
