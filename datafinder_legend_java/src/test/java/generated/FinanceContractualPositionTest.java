package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/contractual_position: do not edit.
public class FinanceContractualPositionTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_position_jan15_before_update() throws Exception {
        LegendHarness.assertRows("finance/expected/contractual_position/position_jan15_before_update.csv", LegendHarness.run("finance/models/finance_mapping_ContractualPosition.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::ContractualPosition.all(%2023-01-12T12:00:00, %2023-01-15)->project(~[Quantity: x|$x.quantity])\n}\n", "finance/contractual_position/position_jan15_before_update"), false, false);
    }

    @Test
    public void t_position_jan15_current() throws Exception {
        LegendHarness.assertRows("finance/expected/contractual_position/position_jan15_current.csv", LegendHarness.run("finance/models/finance_mapping_ContractualPosition.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::ContractualPosition.all(%2023-12-01T12:00:00, %2023-01-15)->project(~[Quantity: x|$x.quantity, Npv: x|$x.npv])\n}\n", "finance/contractual_position/position_jan15_current"), false, false);
    }

    @Test
    public void t_position_jan16_current() throws Exception {
        LegendHarness.assertRows("finance/expected/contractual_position/position_jan16_current.csv", LegendHarness.run("finance/models/finance_mapping_ContractualPosition.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::ContractualPosition.all(%2023-12-01T12:00:00, %2023-01-16)->project(~[Quantity: x|$x.quantity, Npv: x|$x.npv])\n}\n", "finance/contractual_position/position_jan16_current"), false, false);
    }

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_range_before_data() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_range_jan15_jan16() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_range_jan15_jan16_before_update() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_range_jan15_jan17_after_the_update_and_before_the_next_days() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_range_jan15_jan17_before_the_last_day() {}

    @Test
    @Ignore("a range of a bitemporal class: Pure has only allVersionsInRange, of one axis, and Legend refuses it for a bitemporal class (is not supported)")
    public void t_range_jan15_only() {}
}
