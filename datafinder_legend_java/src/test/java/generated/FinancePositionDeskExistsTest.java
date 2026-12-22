package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/position_desk_exists: do not edit.
public class FinancePositionDeskExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_exists_to_many_through_to_one_steps_is_one_row_per_position() throws Exception {
        LegendHarness.assertRows("finance/expected/position_desk_exists/exists_to_many_through_to_one_steps_is_one_row_per_position.csv", LegendHarness.run("finance/models/finance_mapping_ContractualPosition.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::ContractualPosition.all(%2024-09-01T12:00:00)->filter(x|$x.account.desk.accounts->isNotEmpty())->project(~[Quantity: x|$x.quantity])->sort([ascending(~Quantity)])\n}\n", "finance/position_desk_exists/exists_to_many_through_to_one_steps_is_one_row_per_position"), true, false);
    }
}
